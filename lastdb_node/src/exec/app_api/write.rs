//! `POST /app/v6/write`: a list of conditional mutations, committed all or nothing.
//!
//! The call is the same lines on every node and for every database. It asks
//! `mutation_log::admit` what this node's key may do there. A key that may write
//! directly applies the list (`applied`). A key that may only propose signs a
//! proposal (`pending`, see `propose`). A key that may do neither is refused.
//!
//! A `create` writes only when no record holds the key. A `replace` and a
//! `delete` name the revision the caller read and write only when the record
//! is still at it. A mutation whose condition does not hold refuses the list
//! and names that mutation.

use std::time::Instant;

use fold_db::access::AccessContext;
use fold_db::db_operations::{measure_write_phases, WritePhases};
use fold_db::record_replacement::RecordTarget;
use fold_db::schema::types::{CasExpectation, FileWrite, Mutation, MutationType};
use lastdb_api::write::StatusApplied;
use lastdb_api::{
    FieldValues, FileLink, FilePatch, KeyInput, SchemaName, WriteItem, WriteReply, WriteRequest,
    WriteResult,
};
use serde::Deserialize;

use super::database::Target;
use super::refusal::{name_conflict, WrittenKey};
use super::{bad, fail, key_value, ok, require_exact_name, require_write};
use crate::exec::mutation::{commit_mutations, prepare_mutations};
use crate::exec::reply::HostError;
use crate::exec::schema_routes::resolve_schema_name;
use crate::host::ops::WriteTimes;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::log_sync::WritePath;

/// The schema a mutation names.
pub(super) fn schema_of(item: &WriteItem) -> &SchemaName {
    match item {
        WriteItem::Create(m) => &m.schema,
        WriteItem::Replace(m) => &m.schema,
        WriteItem::Delete(m) => &m.schema,
    }
}

fn schema_mut(item: &mut WriteItem) -> &mut SchemaName {
    match item {
        WriteItem::Create(m) => &mut m.schema,
        WriteItem::Replace(m) => &mut m.schema,
        WriteItem::Delete(m) => &mut m.schema,
    }
}

/// The key a mutation names.
pub(super) fn key_of(item: &WriteItem) -> &KeyInput {
    match item {
        WriteItem::Create(m) => &m.key,
        WriteItem::Replace(m) => &m.key,
        WriteItem::Delete(m) => &m.key,
    }
}

pub(in crate::exec) async fn write_route(
    req: &UdsRequest,
    _ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    match write(req, host).await {
        Ok(Written::Applied(body)) => {
            ok::<lastdb_api::route::WriteRoute>(WriteReply::Applied(body))
        }
        Ok(Written::Pending(pending)) => pending.response(),
        Err(error) => fail(&error),
    }
}

/// What a write call did: what `mutation_log::admit` lets this node's key do.
pub(in crate::exec) enum Written {
    /// The node wrote the records and signed the entry.
    Applied(WriteResult),
    /// The node signed a proposal. A node that may decide it publishes it, or does not.
    Pending(super::propose::Pending),
}

async fn write(req: &UdsRequest, host: &Host) -> Result<Written, HostError> {
    let started = Instant::now();
    let (database, items) = parse(req, host)?;
    let key = super::propose::idempotency_key(req)?;
    let mut times = WriteTimes {
        parse: started.elapsed(),
        ..WriteTimes::default()
    };
    let written = run_timed(host, database, items, key, &mut times).await?;
    if matches!(written, Written::Applied(_)) {
        times.handler = started.elapsed();
        host.ops.record_write(&times);
    }
    Ok(written)
}

/// The one write call. It asks what this node's key may do in the database the items name
/// and takes the first that applies: a direct write, a proposal, a refusal. It does not ask
/// which node owns the database.
async fn run_timed(
    host: &Host,
    database: Option<String>,
    items: Vec<WriteItem>,
    key: Option<uuid::Uuid>,
    times: &mut WriteTimes,
) -> Result<Written, HostError> {
    // A prepare-stop hold refuses the write before it stages anything. The guard stays
    // until the write, its mirror onto the signed log and its reply data are done.
    let _admitted = crate::prepare_stop::admit().ok_or_else(HostError::upgrading)?;
    for (index, item) in items.iter().enumerate() {
        require_write(&schema_of(item).0).map_err(|error| error.at(index))?;
    }
    let (target, path) = super::propose::write_path(host, database.as_deref()).await?;
    match path {
        WritePath::Direct => apply(host, items, &target, times, None)
            .await
            .map(Written::Applied),
        WritePath::MemberDirect(grant) => {
            let note = grant
                .encode()
                .map_err(|_| HostError::internal("could not encode the write grant"))?;
            apply(host, items, &target, times, Some(note))
                .await
                .map(Written::Applied)
        }
        WritePath::Propose => super::propose::propose(host, &target, items, key)
            .await
            .map(Written::Pending),
        WritePath::Neither => Err(super::propose::no_permission()),
    }
}

/// Commit `items` in the store of `target` and fill every phase of `times` but `parse` and
/// `handler`.
async fn apply(
    host: &Host,
    mut items: Vec<WriteItem>,
    target: &Target,
    times: &mut WriteTimes,
    note: Option<Vec<u8>>,
) -> Result<WriteResult, HostError> {
    let begun = Instant::now();
    let mut core = WritePhases::default();
    let store = std::sync::Arc::clone(&target.store);
    let commit = async {
        for (index, item) in items.iter_mut().enumerate() {
            let schema = schema_mut(item);
            require_exact_name(host, &schema.0).map_err(|error| error.at(index))?;
            schema.0 = resolve_schema_name(host, &schema.0)
                .map_err(|error| error.at(index))?
                .ok_or_else(|| {
                    HostError::schema_absent(format!("no schema is named {}", schema.0)).at(index)
                })?;
        }
        let located = located_keys(&items);
        let mut mutations = prepare(host, items).await?;
        prepare_mutations(host, &mut mutations).await?;
        for mutation in &mut mutations {
            mutation.log_note = note.clone();
        }
        super::write_signed::prepare_owned(host, &target.id)?;
        let (receipt, phases) = measure_write_phases(commit_mutations(host, mutations)).await;
        core = phases;
        let receipt = receipt.map_err(|error| name_conflict(error, &located))?;
        let revisions: Vec<String> = receipt
            .mutation_ids
            .iter()
            .map(|id| {
                receipt
                    .record_revisions
                    .get(id)
                    .cloned()
                    .ok_or_else(|| HostError::internal("missing mutation revision"))
            })
            .collect::<Result<_, _>>()?;
        Ok::<_, HostError>(revisions)
    };
    let revisions = host.with_records(store, commit).await?;
    let committed = Instant::now();
    // The store signed the write in its commit: sync wakes to send it.
    super::write_signed::mirror_committed(&target.id);
    let core_total = core.lock_wait + core.read_and_stage + core.commit;
    *times = WriteTimes {
        prepare: committed.duration_since(begun).saturating_sub(core_total),
        core,
        after_commit: committed.elapsed(),
        ..*times
    };
    Ok(WriteResult {
        status: StatusApplied,
        written: revisions.len(),
        revisions,
    })
}

async fn prepare(host: &Host, items: Vec<WriteItem>) -> Result<Vec<Mutation>, HostError> {
    let mut mutations = Vec::with_capacity(items.len());
    for (index, item) in items.into_iter().enumerate() {
        let (mut mutation, file, inline) = build(item);
        match file {
            FilePatch::Link(link) => super::write_file::link_file(
                host,
                &mut mutation,
                link.path,
                link.name,
                link.media_type,
            )
            .await
            .map_err(|error| error.at(index))?,
            FilePatch::Clear => mutation.file_write = Some(FileWrite::Clear),
            FilePatch::Absent => {}
        }
        match inline {
            FilePatch::Link(link) => super::write_file::link_inline(
                host,
                &mut mutation,
                &link.path,
                link.name,
                link.media_type,
            )
            .map_err(|error| error.at(index))?,
            FilePatch::Clear => {
                mutation.inline_write = Some(fold_db::record_value::InlineWrite::Clear);
            }
            FilePatch::Absent => {}
        }
        mutations.push(mutation);
    }
    Ok(mutations)
}

fn located_keys(items: &[WriteItem]) -> Vec<WrittenKey> {
    items
        .iter()
        .map(|item| WrittenKey {
            schema: schema_of(item).0.clone(),
            key: key_value(key_of(item)).to_storage_key(),
        })
        .collect()
}

const MAX_MUTATIONS: usize = lastdb_api::limits::MAX_MUTATIONS;

fn parse(req: &UdsRequest, host: &Host) -> Result<(Option<String>, Vec<WriteItem>), HostError> {
    let parsed: WriteRequest =
        serde_json::from_slice(&req.body).map_err(|error| parse_error(&req.body, &error))?;
    let mutations = parsed.mutations;
    let mut database = parsed.database.map(|name| name.0);
    if mutations.is_empty() {
        return Err(bad("mutations must hold at least one mutation"));
    }
    if mutations.len() > MAX_MUTATIONS {
        return Err(bad(format!(
            "mutations holds {} mutations; the limit is {MAX_MUTATIONS}",
            mutations.len()
        )));
    }
    if crate::exec::calling_app::active_database().is_some() {
        database = Some(super::database::selected_id(database.as_deref(), host)?);
    }
    for (index, item) in mutations.iter().enumerate() {
        if key_of(item).hash.is_empty() {
            return Err(bad("key.hash is required").at(index));
        }
    }
    Ok((database, mutations))
}

/// The refusal of a body that does not parse. When the list itself parses, the refusal
/// names the first mutation that does not, so the caller sees `index`.
fn parse_error(body: &[u8], error: &serde_json::Error) -> HostError {
    #[derive(Deserialize)]
    struct Listed<'a> {
        #[serde(borrow)]
        mutations: Vec<&'a serde_json::value::RawValue>,
    }
    let refused = serde_json::from_slice::<Listed<'_>>(body)
        .ok()
        .and_then(|listed| {
            listed
                .mutations
                .iter()
                .enumerate()
                .find_map(|(index, raw)| {
                    serde_json::from_str::<WriteItem>(raw.get())
                        .err()
                        .map(|error| (index, error))
                })
        });
    match refused {
        Some((index, error)) => super::refused_body(format!("mutation {index}: {error}")).at(index),
        None => super::refused_body(format!(
            "invalid {} body: {error}",
            <lastdb_api::route::WriteRoute as lastdb_api::Route>::PATH
        )),
    }
}

/// The engine mutation of one item, and the file and inline file it links or clears.
fn build(item: WriteItem) -> (Mutation, FilePatch, FilePatch) {
    let link = |file: Option<FileLink>| file.map_or(FilePatch::Absent, FilePatch::Link);
    let (schema, key, record, kind, expected, file, inline) = match item {
        WriteItem::Create(m) => (
            m.schema,
            m.key,
            m.record,
            MutationType::Create,
            CasExpectation::Absent,
            link(m.file),
            link(m.inline_file),
        ),
        WriteItem::Replace(m) => (
            m.schema,
            m.key,
            m.record,
            MutationType::Replace,
            CasExpectation::Revision {
                revision: m.revision,
            },
            m.file,
            m.inline_file,
        ),
        WriteItem::Delete(m) => (
            m.schema,
            m.key,
            FieldValues::default(),
            MutationType::Delete,
            CasExpectation::Revision {
                revision: m.revision,
            },
            FilePatch::Absent,
            FilePatch::Absent,
        ),
    };
    let target = RecordTarget {
        schema: schema.0,
        key: key_value(&key),
    };
    let mutation = Mutation::with_uuid(
        String::new(),
        target,
        record.0.into_iter().collect(),
        kind,
        expected,
    );
    (mutation, file, inline)
}

#[cfg(feature = "direct-r2-dev")]
pub(in crate::exec) async fn write_direct_r2_fixture_record(
    host: &Host,
    revision: Option<String>,
    value: &str,
) -> Result<(), String> {
    let mut fields = serde_json::Map::new();
    fields.insert("value".into(), value.into());
    let schema = SchemaName("R2FixtureRecord".into());
    let key = KeyInput::new("first".into());
    let fields = FieldValues(fields);
    let item = match revision {
        Some(revision) => {
            WriteItem::Replace(lastdb_api::WriteReplace::new(schema, key, fields, revision))
        }
        None => WriteItem::Create(lastdb_api::WriteCreate::new(schema, key, fields)),
    };
    let body = WriteRequest::new(vec![item]);
    let request = UdsRequest {
        method: "POST".into(),
        target: <lastdb_api::route::WriteRoute as lastdb_api::Route>::PATH.into(),
        headers: Vec::new(),
        body: serde_json::to_vec(&body).map_err(|error| error.to_string())?,
    };
    match write(&request, host).await {
        Ok(Written::Applied(_)) => Ok(()),
        Ok(Written::Pending(_)) => Err("owner fixture unexpectedly proposed its edit".into()),
        Err(error) => Err(error.message),
    }
}

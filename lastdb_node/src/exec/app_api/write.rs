//! `POST /v1/write`: a list of conditional mutations, committed all or nothing.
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

use std::collections::HashMap;
use std::time::Instant;

use fold_db::access::AccessContext;
use fold_db::db_operations::{measure_write_phases, WritePhases};
use fold_db::record_replacement::RecordTarget;
use fold_db::schema::types::{CasExpectation, FileWrite, KeyValue, Mutation, MutationType};
use lastdb_api::write::StatusApplied;
use lastdb_api::{FilePatch, WriteOp, WriteResult};
use serde::Deserialize;
use serde_json::Value;

use super::database::Target;
use super::refusal::{name_conflict, WrittenKey};
use super::{bad, fail, ok, require_exact_name, require_write};
use crate::exec::mutation::{commit_mutations, prepare_mutations};
use crate::exec::reply::HostError;
use crate::exec::schema_routes::resolve_schema_name;
use crate::host::ops::WriteTimes;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::log_sync::WritePath;

/// The refusal of a write item that sends `alternates`.
const ALTERNATES_REMOVED: &str = "a write sends no alternates: that form is removed. LastDB computes the entries of a field marked as an alternate key from the record; mark a field in the schema instead";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WriteBody {
    mutations: Vec<WriteItem>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WriteItem {
    #[serde(default)]
    pub(super) database: Option<String>,
    pub(super) schema: String,
    pub(super) op: lastdb_api::WriteOp,
    pub(super) key: KeyValue,
    #[serde(default)]
    pub(super) record: Option<HashMap<String, Value>>,
    /// Only to refuse a write that still sends it.
    #[serde(default)]
    alternates: Option<Value>,
    #[serde(default)]
    pub(super) revision: Option<String>,
    /// Absent keeps a replace's file. JSON null clears it. An object links a path.
    #[serde(
        default,
        deserialize_with = "lastdb_api::FilePatch::deserialize_present"
    )]
    pub(super) file: lastdb_api::FilePatch,
    /// Absent keeps a replace's inline file. JSON null clears it. An object links a path.
    #[serde(
        default,
        deserialize_with = "lastdb_api::FilePatch::deserialize_present"
    )]
    pub(super) inline_file: lastdb_api::FilePatch,
}

pub(in crate::exec) async fn write_route(
    req: &UdsRequest,
    _ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    match write(req, host).await {
        Ok(Written::Applied(body)) => ok(&body),
        Ok(Written::Pending(pending)) => pending.response(),
        Err(error) => fail(&error),
    }
}

/// What a write call did: what `mutation_log::admit` lets this node's key do.
pub(in crate::exec) enum Written {
    /// The node wrote the records and signed the entry. The body has `written` and `revisions`.
    Applied(Value),
    /// The node signed a proposal. A node that may decide it publishes it, or does not.
    Pending(super::propose::Pending),
}

async fn write(req: &UdsRequest, host: &Host) -> Result<Written, HostError> {
    let started = Instant::now();
    let items = parse(req, host)?;
    let key = super::propose::idempotency_key(req)?;
    let mut times = WriteTimes {
        parse: started.elapsed(),
        ..WriteTimes::default()
    };
    let written = run_timed(host, items, key, &mut times).await?;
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
    items: Vec<WriteItem>,
    key: Option<uuid::Uuid>,
    times: &mut WriteTimes,
) -> Result<Written, HostError> {
    // A prepare-stop hold refuses the write before it stages anything. The guard stays
    // until the write, its mirror onto the signed log and its reply data are done.
    let _admitted = crate::prepare_stop::admit().ok_or_else(HostError::upgrading)?;
    for (index, item) in items.iter().enumerate() {
        require_write(&item.schema).map_err(|error| error.at(index))?;
    }
    let database = items.first().and_then(|item| item.database.clone());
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
) -> Result<Value, HostError> {
    let begun = Instant::now();
    let mut core = WritePhases::default();
    let store = std::sync::Arc::clone(&target.store);
    let commit = async {
        for (index, item) in items.iter_mut().enumerate() {
            require_exact_name(host, &item.schema).map_err(|error| error.at(index))?;
            item.schema = resolve_schema_name(host, &item.schema)
                .map_err(|error| error.at(index))?
                .ok_or_else(|| {
                    HostError::schema_absent(format!("no schema is named {}", item.schema))
                        .at(index)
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
    let result = WriteResult {
        status: StatusApplied,
        written: revisions.len(),
        revisions,
    };
    serde_json::to_value(result).map_err(|_| HostError::internal("failed to encode write reply"))
}

async fn prepare(host: &Host, items: Vec<WriteItem>) -> Result<Vec<Mutation>, HostError> {
    let mut mutations = Vec::with_capacity(items.len());
    for (index, mut item) in items.into_iter().enumerate() {
        let file = std::mem::replace(&mut item.file, FilePatch::Absent);
        let inline = std::mem::replace(&mut item.inline_file, FilePatch::Absent);
        let mut mutation = build(item);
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
            schema: item.schema.clone(),
            key: item.key.to_storage_key(),
        })
        .collect()
}

const MAX_MUTATIONS: usize = lastdb_api::limits::MAX_MUTATIONS;

fn parse(req: &UdsRequest, host: &Host) -> Result<Vec<WriteItem>, HostError> {
    let mut parsed: WriteBody = serde_json::from_slice(&req.body)
        .map_err(|error| bad(format!("invalid /v1/write body: {error}")))?;
    if parsed.mutations.is_empty() {
        return Err(bad("mutations must hold at least one mutation"));
    }
    if parsed.mutations.len() > MAX_MUTATIONS {
        return Err(bad(format!(
            "mutations holds {} mutations; the limit is {MAX_MUTATIONS}",
            parsed.mutations.len()
        )));
    }
    if crate::exec::calling_app::active_database().is_some() {
        for (index, item) in parsed.mutations.iter_mut().enumerate() {
            item.database = Some(
                super::database::selected_id(item.database.as_deref(), host)
                    .map_err(|error| error.at(index))?,
            );
        }
    }
    for index in 0..parsed.mutations.len() {
        if parsed.mutations[index].database != parsed.mutations[0].database {
            return Err(bad("every mutation in one write names the same database").at(index));
        }
        let item = &parsed.mutations[index];
        if item.alternates.is_some() {
            return Err(bad(ALTERNATES_REMOVED).at(index));
        }
        let (record, revision) = (item.record.is_some(), item.revision.is_some());
        let shape = match item.op {
            WriteOp::Create if matches!(item.file, FilePatch::Clear) => {
                Err("a create names a file by path or omits it")
            }
            WriteOp::Create if matches!(item.inline_file, FilePatch::Clear) => {
                Err("a create names an inline file by path or omits it")
            }
            WriteOp::Create if record && !revision => Ok(()),
            WriteOp::Create => Err("a create carries a record and no revision"),
            WriteOp::Replace if record && revision => Ok(()),
            WriteOp::Replace => Err("a replace carries a record and the revision it replaces"),
            WriteOp::Delete
                if !matches!(item.file, FilePatch::Absent)
                    || !matches!(item.inline_file, FilePatch::Absent) =>
            {
                Err("a delete carries no file")
            }
            WriteOp::Delete if !record && revision => Ok(()),
            WriteOp::Delete => Err("a delete carries the revision it deletes and no record"),
        };
        if let Err(message) = shape {
            return Err(bad(message).at(index));
        }
    }
    Ok(parsed.mutations)
}

fn mutation_type(op: WriteOp) -> MutationType {
    match op {
        WriteOp::Create => MutationType::Create,
        WriteOp::Replace => MutationType::Replace,
        WriteOp::Delete => MutationType::Delete,
    }
}

fn build(item: WriteItem) -> Mutation {
    let expected = item.revision.map_or(CasExpectation::Absent, |revision| {
        CasExpectation::Revision { revision }
    });
    let target = RecordTarget {
        schema: item.schema,
        key: item.key,
    };
    Mutation::with_uuid(
        String::new(),
        target,
        item.record.unwrap_or_default(),
        mutation_type(item.op),
        expected,
    )
}

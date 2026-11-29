//! The owner's inbox: deciding member proposals on an owner device.
//!
//! Only the owner's signature changes a shared database. The receiver of an owner
//! device keeps each member proposal it reads as an inbox row (`personal::cited`).
//! After the read of a turn, the device decides each inbox row once, by order
//! value:
//!
//! - accepted: the change is an ordinary owner write. The store signs it in the
//!   commit (capture), and the entry cites the proposal in `incorporated_from`,
//!   so an acceptance is never committed without its entry or signed without
//!   its change;
//! - not accepted: the owner signs a `heads` entry that cites the proposal.
//!
//! Both commit the decided row and delete the inbox row in the same transaction,
//! so a proposal is decided once, also across a restart. Another owner device that
//! decided first leaves the decided row through its entry, which takes the
//! proposal out of this device's inbox as well.
//!
//! A `write` grant lets a member change any record. A `submit` grant lets it
//! create records and change the ones it created (`created_by`). A proposal names
//! the record state it expects by the stamp of the write that won the record,
//! which is the same on the member's replica and on every owner device; a
//! proposal whose expected state no longer holds is not accepted. A failure that
//! is not about the proposal (storage, signing) decides nothing, and the next
//! turn retries.
//!
//! A proposal is sealed to the owner's node key (`crate::owner_seal`), so only
//! the owner's devices can open it.

use std::collections::{HashMap, HashSet};

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::fold_db_core::FoldDB;
use fold_db::record_replacement::RecordTarget;
use fold_db::schema::types::{CasExpectation, Mutation, MutationType};
use fold_db::schema::SchemaError;
use mutation_log::{
    entry_hash, proposal_may_write, stream_id_of, DeviceHead, DeviceId, EntryHash, GrantBook,
    NodeKey, ProposalBase, SignedEntry,
};
use serde_json::Value;

use super::chain_author;
use super::incorporate_publish::{citation, decline};
use super::personal::{cited, Ctx};
use super::relay::StreamHead as RelayStream;
use crate::database_author::Acceptance;
use crate::owner_seal::OwnerOpener;

/// Renew the grants that are due, then decide every proposal in the inbox of the
/// shared database `ctx` names. The caller holds the turn lock of the database.
pub(super) async fn moderate(ctx: &Ctx<'_>, streams: &[RelayStream]) -> Result<(), String> {
    let renewed = Box::pin(super::chain_renewal::renew_owned(
        ctx.host,
        &ctx.store,
        &ctx.database_id,
    ))
    .await;
    let decided = Box::pin(decide_inbox(ctx, streams)).await;
    decided.and(renewed)
}

async fn decide_inbox(ctx: &Ctx<'_>, streams: &[RelayStream]) -> Result<(), String> {
    let pending = cited::inbox(&ctx.store).await?;
    if pending.is_empty() {
        return Ok(());
    }
    let target = chain_author::owned_target(ctx.host, &ctx.database_id)
        .map_err(|error| error.reply().message.to_owned())?;
    let opener = OwnerOpener::new(&ctx.identity.signing_key, &ctx.database_id)?;
    let owner = ctx.birth_entry.header().node_key;
    let book = cited::grant_book(&ctx.store).await?;
    let now_ms = fold_db::clock::unix_millis();
    let mut waiting = HashSet::new();
    for entry in pending {
        let stream = stream_id_of(&entry);
        // The entry that accepts a proposal orders after it, and the store
        // stamps it with this node's clock. A proposal at or past that clock
        // waits for a later turn with the rest of its stream, so a member clock
        // ahead of the owner's delays only that member.
        if waiting.contains(&stream) || entry.header().lamport >= now_ms {
            waiting.insert(stream);
            continue;
        }
        let planned = plan(&ctx.store, &book, &owner, &opener, &entry).await?;
        let accepted = match planned {
            Some(mutation) => Box::pin(accept(&ctx.store, mutation)).await?,
            None => false,
        };
        if !accepted {
            let others = owner_tips(ctx, streams).await?;
            Box::pin(decline(&target, &entry, others)).await?;
        }
    }
    Ok(())
}

/// The heads of the owner's device streams that this store holds, other than this
/// device's own stream, whose head the entry itself knows.
async fn owner_tips(ctx: &Ctx<'_>, streams: &[RelayStream]) -> Result<Vec<DeviceHead>, String> {
    let mut devices: Vec<String> = streams
        .iter()
        .filter(|stream| {
            stream.writer == ctx.publisher_hex
                && stream.device_id != ctx.device_hex
                && stream.device_id != ctx.snapshot_device_hex
        })
        .map(|stream| stream.device_id.clone())
        .collect();
    if !devices.contains(&ctx.birth_device_hex) {
        devices.push(ctx.birth_device_hex.clone());
    }
    let names: Vec<String> = devices
        .iter()
        .map(|device| format!("{}:{device}", ctx.publisher_hex))
        .collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    let mut tips = Vec::with_capacity(devices.len());
    for (device, head) in devices.iter().zip(heads) {
        let Some(head) = head else { continue };
        tips.push(DeviceHead {
            device_id: DeviceId::from_hex(device)
                .map_err(|_| "a stream of this database names a bad device id".to_owned())?,
            writer_seq: head.seq,
            entry_hash: EntryHash::from_hex(&head.hash)
                .map_err(|_| "a stream head row holds a bad hash".to_owned())?,
        });
    }
    Ok(tips)
}

/// The record state a proposal expects.
enum Expect {
    Absent,
    /// The stamp of the write that won the live record. `None` names no write,
    /// so it never matches.
    Stamp(Option<ReplayStamp>),
}

struct Intent {
    mutation_type: MutationType,
    expected: Expect,
    fields: HashMap<String, Value>,
    alternates: signed_history_materialize::Alternates,
}

/// The owner write that accepts `entry`, or `None` when it is not accepted.
/// `Err` means nothing was decided.
async fn plan(
    store: &FoldDB,
    book: &GrantBook,
    owner: &NodeKey,
    opener: &OwnerOpener,
    entry: &SignedEntry,
) -> Result<Option<Mutation>, String> {
    // A proposal opens only with the owner key. One sealed with the shared read
    // key, which every member could read, is declined.
    let Some((namespace, payload)) = opener.decode(entry) else {
        return Ok(None);
    };
    let Ok(intent) = parse_intent(&payload.value) else {
        return Ok(None);
    };
    let proposer = entry.header().node_key;
    let Ok(record_key) = signed_history_materialize::canonical_record_key_from_joined(
        store,
        &namespace,
        &payload.record_key,
    ) else {
        return Ok(None);
    };
    let Ok(at) = signed_history_materialize::key_value(store, &namespace, &record_key) else {
        return Ok(None);
    };
    let live =
        signed_history_materialize::read_revision_and_creator(store, &namespace, &record_key)
            .await?;
    let winner = match &live {
        None => None,
        Some((_, creator)) => {
            let stamp = store
                .mutation_manager()
                .replay_winner_of(&namespace, &at)
                .await
                .map_err(|error| error.to_string())?;
            // A record no proposer created counts as the owner's.
            let creator = creator
                .as_deref()
                .and_then(|hex| NodeKey::from_hex(hex).ok())
                .unwrap_or(*owner);
            Some((stamp, creator))
        }
    };
    // The role in force when the member signed the proposal.
    let role = book.state().role_at(&proposer, entry.header().lamport);
    let base = match &intent.expected {
        Expect::Absent => ProposalBase::Absent,
        Expect::Stamp(stamp) => ProposalBase::Record(stamp.clone().map(Some)),
    };
    if !proposal_may_write(role, &proposer, base, winner) {
        return Ok(None);
    }
    let expected = match (&intent.expected, live) {
        (Expect::Absent, _) => CasExpectation::Absent,
        (Expect::Stamp(_), Some((revision, _))) => CasExpectation::Revision { revision },
        (Expect::Stamp(_), None) => return Ok(None),
    };
    let Some(alternates) = target_alternates(store, &namespace, &record_key, &intent).await? else {
        return Ok(None);
    };
    let target = RecordTarget {
        schema: namespace,
        key: at,
        alternates,
    };
    if intent.mutation_type != MutationType::Delete
        && signed_history_materialize::check_shared_record_size(&target, &intent.fields).is_err()
    {
        return Ok(None);
    }
    let proposal = entry_hash(entry).map_err(|error| error.to_string())?;
    // Every owner device names the acceptance of a proposal the same way.
    let mut mutation = Mutation::with_uuid(
        format!("accept-{}", proposal.to_hex()),
        target,
        intent.fields,
        intent.mutation_type,
        expected,
    );
    mutation.writer = Some(proposer.to_hex());
    let acceptance = Acceptance {
        proposal,
        lamport: entry.header().lamport,
        from: citation(entry)?,
    };
    mutation.log_note = Some(acceptance.encode()?);
    // The proposal's cited row and decided row `published` commit with the
    // accepting write, and its inbox row goes, as a member replica keeps them.
    mutation.log_rows = cited::accepted_rows(entry)?;
    Ok(Some(mutation))
}

/// Commit the accepting write; the store validates it (schema, field types,
/// key shape, expected revision) and signs it in the commit. `false` when the
/// store refused it because of what the proposal asks.
async fn accept(store: &FoldDB, mutation: Mutation) -> Result<bool, String> {
    match store
        .mutation_manager()
        .write_mutations_receipt(vec![mutation])
        .await
    {
        Ok(_) => Ok(true),
        Err(error) if about_the_proposal(&error) => Ok(false),
        Err(error) => Err(error.to_string()),
    }
}

/// The alternate keys of the accepting write, or `None` when the proposal's
/// alternates do not fit the schema.
async fn target_alternates(
    store: &FoldDB,
    namespace: &str,
    record_key: &str,
    intent: &Intent,
) -> Result<Option<signed_history_materialize::Alternates>, String> {
    if intent.mutation_type == MutationType::Delete {
        let alternates = signed_history_materialize::read_alternates(store, namespace, record_key)
            .await?
            .unwrap_or_default();
        return Ok(Some(alternates));
    }
    Ok(
        signed_history_materialize::resolve_alternates(store, namespace, intent.alternates.clone())
            .ok(),
    )
}

/// True when the store refused the write because of what the proposal asks,
/// not because the store could not serve it.
fn about_the_proposal(error: &SchemaError) -> bool {
    matches!(
        error,
        SchemaError::NotFound(_)
            | SchemaError::Blocked(_)
            | SchemaError::InvalidField(_)
            | SchemaError::InvalidData(_)
            | SchemaError::CasConflict { .. }
            | SchemaError::RecordTooLarge { .. }
    )
}

fn parse_intent(value: &[u8]) -> Result<Intent, ()> {
    let Value::Object(doc) = serde_json::from_slice(value).map_err(|_| ())? else {
        return Err(());
    };
    let kind = doc.get("mutation_type").and_then(Value::as_str).ok_or(())?;
    let mutation_type = match kind {
        "create" => MutationType::Create,
        "replace" => MutationType::Replace,
        "delete" => MutationType::Delete,
        _ => return Err(()),
    };
    let expected = match doc.get("expected") {
        Some(Value::Object(exp)) if exp.get("type").and_then(Value::as_str) == Some("absent") => {
            Expect::Absent
        }
        Some(Value::Object(exp)) if exp.get("type").and_then(Value::as_str) == Some("stamp") => {
            match exp.get("stamp") {
                Some(Value::Null) => Expect::Stamp(None),
                Some(stamp @ Value::Object(_)) => {
                    Expect::Stamp(Some(serde_json::from_value(stamp.clone()).map_err(|_| ())?))
                }
                _ => return Err(()),
            }
        }
        _ => return Err(()),
    };
    let (fields, alternates) = if kind == "delete" {
        (
            HashMap::new(),
            signed_history_materialize::Alternates::new(),
        )
    } else {
        let record = doc.get("record").ok_or(())?;
        let raw = serde_json::to_vec(record).map_err(|_| ())?;
        let mut decoded = signed_history_materialize::decode_record_value(&raw)
            .map_err(|_| ())?
            .ok_or(())?;
        if let Some(val) = doc.get("alternates").filter(|v| !v.is_null()) {
            decoded.alternates = serde_json::from_value(val.clone()).map_err(|_| ())?;
        }
        (decoded.fields, decoded.alternates)
    };
    Ok(Intent {
        mutation_type,
        expected,
        fields,
        alternates,
    })
}

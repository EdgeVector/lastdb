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
//! create records and change the ones it created (`created_by`): the record rule
//! (`proposal::rule`), which the member's device ran before it sent. A proposal names
//! the record state it expects by the stamp of the write that won the record,
//! which is the same on the member's replica and on every owner device; a
//! proposal whose expected state no longer holds is not accepted. A failure that
//! is not about the proposal (storage, signing) decides nothing, and the next
//! turn retries.
//!
//! A proposal is sealed to the owner's node key (`crate::owner_seal`), so only
//! the owner's devices can open it.

use std::collections::{HashMap, HashSet};

use fold_db::fold_db_core::FoldDB;
use fold_db::record_replacement::RecordTarget;
use fold_db::schema::types::{CasExpectation, Mutation, MutationType};
use fold_db::schema::SchemaError;
use mutation_log::{
    stream_id_of, DeviceHead, EntryId, GrantBook, IntentMutation, NodeKey, ProposalIntent,
    SignedEntry, StreamId,
};
use serde_json::Value;

use super::chain_author;
use super::incorporate_publish::decline;
use super::personal::{cited, Ctx};
use super::proposal::rule::{self, Expect};
use super::relay::StreamHead as RelayStream;
use crate::database_author::Acceptance;
use crate::owner_seal::OwnerOpener;

/// Deadlines discovered during one owner moderation pass.
#[derive(Default)]
pub(in crate::log_sync) struct ModerateOutcome {
    pub(in crate::log_sync) renewal_at_ms: Option<u64>,
    pub(in crate::log_sync) inbox_due_at_ms: Option<u64>,
}

/// Renew the grants that are due, then decide every proposal in the inbox of the
/// shared database `ctx` names. The caller holds the turn lock of the database.
pub(in crate::log_sync) async fn moderate(
    ctx: &Ctx<'_>,
    streams: &[RelayStream],
) -> Result<ModerateOutcome, String> {
    // A database that waits for a newer LastDB signs nothing on this device: no decision
    // and no renewal. Both are due again in the first turn of a build that reads on.
    let paused = crate::database_author::of(&ctx.host.home, &ctx.database_id)
        .is_some_and(|author| author.refuse_paused().is_err());
    if paused {
        return Ok(ModerateOutcome::default());
    }
    let renewed = Box::pin(super::chain_renewal::renew_owned(
        ctx.host,
        &ctx.store,
        &ctx.database_id,
    ))
    .await;
    let decided = Box::pin(decide_inbox(ctx, streams)).await;
    let inbox_due_at_ms = decided?;
    let renewal_at_ms = renewed?;
    Ok(ModerateOutcome {
        renewal_at_ms,
        inbox_due_at_ms,
    })
}

async fn decide_inbox(ctx: &Ctx<'_>, streams: &[RelayStream]) -> Result<Option<u64>, String> {
    let (mut pending, mut after) = cited::inbox(&ctx.store, None).await?;
    if pending.is_empty() {
        return Ok(None);
    }
    let target = chain_author::owned_target(ctx.host, &ctx.database_id)
        .map_err(|error| error.reply().message.into_owned())?;
    let opener = OwnerOpener::new(&ctx.identity.signing_key, &ctx.database_id)?;
    let owner = ctx.creation_entry.header().signer;
    let book = cited::grant_book(&ctx.store).await?;
    let now_ms = fold_db::clock::unix_millis();
    let mut waiting = HashSet::new();
    let mut next_due_ms: Option<u64> = None;
    loop {
        for entry in pending {
            let stream = stream_id_of(&entry);
            // The entry that accepts a proposal orders after it, and the store
            // stamps it with this node's clock. A proposal at or past that clock
            // waits for a later turn with the rest of its stream, so a member clock
            // ahead of the owner's delays only that member.
            if waiting.contains(&stream) {
                continue;
            }
            if entry.header().time_ms >= now_ms {
                waiting.insert(stream);
                let due = entry.header().time_ms.saturating_add(1);
                next_due_ms = Some(next_due_ms.map_or(due, |prev| prev.min(due)));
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
        let Some(key) = after else {
            break;
        };
        (pending, after) = cited::inbox(&ctx.store, Some(&key)).await?;
    }
    Ok(next_due_ms)
}

/// The heads of the owner's device streams that this store holds, other than this
/// device's own stream, whose head the entry itself knows.
async fn owner_tips(ctx: &Ctx<'_>, streams: &[RelayStream]) -> Result<Vec<DeviceHead>, String> {
    let mut devices: Vec<String> = streams
        .iter()
        .filter(|stream| {
            stream.writer == ctx.owner_hex
                && stream.stream != ctx.device_hex
                && stream.stream != ctx.snapshot_device_hex
        })
        .map(|stream| stream.stream.clone())
        .collect();
    if !devices.contains(&ctx.creation_device_hex) {
        devices.push(ctx.creation_device_hex.clone());
    }
    let names: Vec<String> = devices
        .iter()
        .map(|device| format!("{}:{device}", ctx.owner_hex))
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
            stream: StreamId::from_hex(device)
                .map_err(|_| "a stream of this database names a bad device id".to_owned())?,
            seq: head.seq,
            entry_id: EntryId::from_hex(&head.hash)
                .map_err(|_| "a stream head row holds a bad hash".to_owned())?,
        });
    }
    Ok(tips)
}

struct Intent {
    mutation_type: MutationType,
    expected: Expect,
    fields: HashMap<String, Value>,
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
    let proposer = entry.header().signer;
    let Ok(record_key) =
        shared_record::canonical_record_key_from_joined(store, &namespace, &payload.record_key)
    else {
        return Ok(None);
    };
    let Ok(at) = shared_record::key_value(store, &namespace, &record_key) else {
        return Ok(None);
    };
    let live = rule::live(store, &namespace, &record_key, &at, owner).await?;
    // The role in force when the member signed the proposal.
    let signed_at = entry.header().time_ms;
    if !rule::may_write(book, &proposer, signed_at, &intent.expected, live.as_ref()) {
        return Ok(None);
    }
    let expected = match (&intent.expected, live) {
        (Expect::Absent, _) => CasExpectation::Absent,
        (Expect::Stamp(_), Some(live)) => CasExpectation::Revision {
            revision: live.revision,
        },
        (Expect::Stamp(_), None) => return Ok(None),
    };
    let target = RecordTarget {
        schema: namespace,
        key: at,
    };
    if intent.mutation_type != MutationType::Delete
        && shared_record::check_shared_record_size(&target, &intent.fields).is_err()
    {
        return Ok(None);
    }
    let proposal = entry.id();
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
        time: entry.header().time_ms,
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

/// True when the store refused the write because of what the proposal asks,
/// not because the store could not serve it.
fn about_the_proposal(error: &SchemaError) -> bool {
    matches!(
        error,
        SchemaError::NotFound(_)
            | SchemaError::InvalidField(_)
            | SchemaError::InvalidData(_)
            | SchemaError::CasConflict { .. }
            | SchemaError::RecordTooLarge { .. }
    )
}

fn parse_intent(value: &[u8]) -> Result<Intent, ()> {
    let intent: ProposalIntent = serde_json::from_slice(value).map_err(|_| ())?;
    let mutation_type = match intent.mutation_type {
        IntentMutation::Create => MutationType::Create,
        IntentMutation::Replace => MutationType::Replace,
        IntentMutation::Delete => MutationType::Delete,
    };
    let fields = match (intent.mutation_type, intent.record) {
        (IntentMutation::Delete, _) => HashMap::new(),
        (_, Some(record)) => {
            let raw = serde_json::to_vec(&record).map_err(|_| ())?;
            shared_record::decode_record_value(&raw)
                .map_err(|_| ())?
                .ok_or(())?
                .fields
        }
        (_, None) => return Err(()),
    };
    Ok(Intent {
        mutation_type,
        expected: Expect::from_intent(intent.expected),
        fields,
    })
}

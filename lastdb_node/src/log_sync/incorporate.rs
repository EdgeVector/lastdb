//! Publisher auto-incorporation of member proposal entries: the inbox.
//!
//! Only the publisher's signature changes a database. After the publisher
//! pulls member streams, it decides each undecided proposal once, in the order
//! the members signed them:
//!
//! - accepted: the change is an ordinary owner write. The store signs it in the
//!   commit (capture), and the entry cites the proposal in `incorporated_from`,
//!   so an acceptance is never committed without its entry or signed without
//!   its change;
//! - not accepted: the publisher signs a `heads` entry that cites the proposal.
//!
//! A `write` grant lets a member change any record. A `submit` grant lets it
//! create records and change the ones it created. A proposal whose expected
//! record state no longer holds is not accepted. A failure that is not about
//! the proposal (storage, signing) decides nothing, and the next turn retries.
//!
//! A proposal is sealed to the owner's node key (`crate::owner_seal`), so only
//! the owner's devices can open it.

use std::collections::{HashMap, HashSet};

use fold_db::fold_db_core::FoldDB;
use fold_db::record_replacement::RecordTarget;
use fold_db::schema::types::{CasExpectation, Mutation, MutationType};
use fold_db::schema::SchemaError;
use mutation_log::{
    entry_hash, proposal_may_write, stream_id_of, EntryHash, NodeKey, ProposalBase, Role,
    SignedEntry,
};
use serde_json::Value;

use super::chain_author;
use super::history_store::HistoryMap;
use super::incorporate_publish::{citation, decline};
use super::materialize;
use crate::database_author::Acceptance;
use crate::host::Host;
use crate::owner_seal::OwnerOpener;

/// Resolve every unresolved proposal on an owned shareable database.
pub(super) async fn resolve_owned(
    host: &Host,
    histories: &HistoryMap,
    store: &FoldDB,
    database_id: &str,
) -> Result<(), String> {
    // A device that joined the database by id signs nothing before the birth
    // reaches it; another device of the owner decides meanwhile.
    if !super::owned_capture::can_sign(host, database_id) {
        return Ok(());
    }
    let runtime = store.db_ops().native_runtime();
    if !runtime.captures_accepted() {
        return Err("a shared database this node owns does not capture its writes".into());
    }
    let identity = chain_author::identity_of(host).map_err(|e| e.reply().message.to_owned())?;
    let lock = histories.write_lock(database_id);
    let _guard = lock.lock().await;
    // Decisions committed before this turn are in the history first, so none
    // is made twice.
    super::owned_capture::fold_committed(histories, &host.home, database_id, &runtime)?;
    let pending = histories.with_mut(database_id, |history| {
        history
            .unresolved_proposals()
            .into_iter()
            .cloned()
            .collect::<Vec<_>>()
    })?;
    if pending.is_empty() {
        return Ok(());
    }
    let opener = OwnerOpener::new(&identity.signing_key, database_id)?;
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
        // Reading the history into the store is a replay, which the store
        // does not capture; only the accepting write is signed.
        let planned = runtime
            .replay_accepted(Box::pin(plan(
                store,
                histories,
                database_id,
                &opener,
                &entry,
            )))
            .await?;
        let accepted = match planned {
            Some(mutation) => Box::pin(accept(store, mutation)).await?,
            None => false,
        };
        if accepted {
            super::owned_capture::fold_committed(histories, &host.home, database_id, &runtime)?;
        } else {
            Box::pin(decline(host, histories, database_id, &identity, &entry)).await?;
        }
    }
    Box::pin(materialize::rematerialize(
        histories,
        database_id,
        store,
        &host.home,
        None,
        None,
    ))
    .await
}

/// The record state a proposal expects, in history terms.
enum Expect {
    Absent,
    /// The history entry that wrote the record. `None` names no entry, so it
    /// never matches.
    Entry(Option<EntryHash>),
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
    histories: &HistoryMap,
    database_id: &str,
    opener: &OwnerOpener,
    entry: &SignedEntry,
) -> Result<Option<Mutation>, String> {
    let history = histories.snapshot(database_id)?;
    // A proposal opens only with the owner key. One sealed with the shared read
    // key, which every member could read, is declined.
    let Some((namespace, payload)) = opener.decode(entry) else {
        return Ok(None);
    };
    let Ok(intent) = parse_intent(&payload.value) else {
        return Ok(None);
    };
    let proposer = entry.header().node_key;
    let Ok(canon_key) = signed_history_materialize::canonical_record_key_from_joined(
        store,
        &namespace,
        &payload.record_key,
    ) else {
        return Ok(None);
    };
    let key = (namespace.clone(), canon_key);
    signed_history_materialize::reconcile_keys(store, &history, std::slice::from_ref(&key)).await?;
    let standing = Standing {
        // The role in force when the member signed the proposal.
        role: history.grants().role_at(&proposer, entry.header().lamport),
        winner: history
            .records()
            .get(&key)
            .filter(|record| !record.value.is_empty())
            .map(|record| (record.entry, record.creator)),
    };
    if !standing.allows(&intent.expected, &proposer) {
        return Ok(None);
    }
    let Ok(at) = signed_history_materialize::key_value(store, &key.0, &key.1) else {
        return Ok(None);
    };
    let expected = match intent.expected {
        Expect::Absent => CasExpectation::Absent,
        Expect::Entry(_) => {
            let revision = signed_history_materialize::read_revision(store, &key.0, &key.1)
                .await?
                .ok_or("the store lacks a record its history holds")?;
            CasExpectation::Revision { revision }
        }
    };
    let Some(prepared) = prepare_target_payload(store, &key.0, &key.1, &intent).await? else {
        return Ok(None);
    };
    let target = RecordTarget {
        schema: key.0.clone(),
        key: at,
        alternates: prepared.alternates,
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
    // The decided row `published` and the proposal's cited row commit with the
    // accepting write, as a member replica keeps them.
    mutation.log_rows = super::personal::cited::accepted_rows(entry)?;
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

struct TargetPayload {
    alternates: signed_history_materialize::Alternates,
}

async fn prepare_target_payload(
    store: &FoldDB,
    namespace: &str,
    record_key: &str,
    intent: &Intent,
) -> Result<Option<TargetPayload>, String> {
    if intent.mutation_type == MutationType::Delete {
        let alternates = signed_history_materialize::read_alternates(store, namespace, record_key)
            .await?
            .unwrap_or_default();
        return Ok(Some(TargetPayload { alternates }));
    }
    let Ok(alternates) =
        signed_history_materialize::resolve_alternates(store, namespace, intent.alternates.clone())
    else {
        return Ok(None);
    };
    Ok(Some(TargetPayload { alternates }))
}

/// What the publisher's history says about a proposer and the record it names.
struct Standing {
    role: Option<Role>,
    /// The live record's winning entry and its creator, when one exists.
    winner: Option<(EntryHash, NodeKey)>,
}

impl Standing {
    /// A `write` grant may change any record. A `submit` grant may create a
    /// record and change one it created. The expected state must be the one
    /// the history holds: a record's revision is node local, so a proposal
    /// names the history entry that wrote the record.
    fn allows(&self, expected: &Expect, proposer: &NodeKey) -> bool {
        let base = match expected {
            Expect::Absent => ProposalBase::Absent,
            Expect::Entry(entry) => ProposalBase::Entry(*entry),
        };
        proposal_may_write(self.role, proposer, base, self.winner)
    }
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
        Some(Value::Object(exp)) if exp.get("type").and_then(Value::as_str) == Some("entry") => {
            match exp.get("entry") {
                Some(Value::String(hex)) => {
                    Expect::Entry(Some(EntryHash::from_hex(hex).map_err(|_| ())?))
                }
                Some(Value::Null) => Expect::Entry(None),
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

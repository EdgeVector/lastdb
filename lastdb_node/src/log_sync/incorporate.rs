//! Publisher auto-incorporation of member proposal entries.
//!
//! Only the publisher's signature changes a database. After the publisher
//! pulls member streams, it decides each undecided proposal once, in the order
//! the members signed them:
//!
//! - accepted: the change is written and signed as a direct entry that cites
//!   the proposal in `incorporated_from`;
//! - not accepted: the publisher signs a `heads` entry that cites the proposal.
//!
//! A `write` grant lets a member change any record. A `submit` grant lets it
//! create records and change the ones it created. A proposal whose expected
//! record state no longer holds is not accepted. A failure that is not about
//! the proposal (storage, signing) decides nothing, and the next turn retries.
//!
//! A proposal is sealed to the owner's node key (`crate::owner_seal`), so only
//! the owner's devices can open it.

use std::collections::HashMap;

use fold_db::fold_db_core::FoldDB;
use fold_db::record_replacement::RecordTarget;
use fold_db::schema::types::{CasExpectation, Mutation, MutationType};
use fold_db::schema::SchemaError;
use mutation_log::{EntryHash, NodeKey, Role, SignedEntry};
use serde_json::Value;

use super::chain_author;
use super::history_store::HistoryMap;
use super::incorporate_publish::{decline, publish, Ready};
use super::materialize;
use crate::host::Host;
use crate::owner_seal::OwnerOpener;

/// Resolve every unresolved proposal on an owned shareable database.
pub(super) async fn resolve_owned(
    host: &Host,
    histories: &HistoryMap,
    store: &FoldDB,
    database_id: &str,
) -> Result<(), String> {
    let identity = chain_author::identity_of(host).map_err(|e| e.reply().message.to_owned())?;
    let lock = histories.write_lock(database_id);
    let _guard = lock.lock().await;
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
    // The store captures its own writes. A decision is signed on its own (the
    // entry cites the proposal), so the store change of an accepted proposal is
    // applied as a replay, which the store does not capture again.
    let runtime = store.db_ops().native_runtime();
    for entry in pending {
        let deciding = Box::pin(decide(store, histories, database_id, &opener, &entry));
        let decided = if runtime.captures_accepted() {
            runtime.replay_accepted(deciding).await?
        } else {
            deciding.await?
        };
        match decided {
            Decision::Accept(ready) => {
                // The store already holds the validated write from decide. An
                // entry that cannot be signed leaves no record behind.
                let key = (ready.namespace.clone(), ready.key.clone());
                if let Err(error) = Box::pin(publish(
                    host,
                    histories,
                    database_id,
                    &identity,
                    &entry,
                    &ready,
                ))
                .await
                {
                    let _ = Box::pin(materialize::revert_unsigned(
                        host,
                        database_id,
                        store,
                        &[key],
                    ))
                    .await;
                    return Err(error);
                }
            }
            Decision::Decline => {
                Box::pin(decline(host, histories, database_id, &identity, &entry)).await?;
            }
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

enum Decision {
    Accept(Ready),
    Decline,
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

/// Decide one proposal. `Err` means nothing was decided.
async fn decide(
    store: &FoldDB,
    histories: &HistoryMap,
    database_id: &str,
    opener: &OwnerOpener,
    entry: &SignedEntry,
) -> Result<Decision, String> {
    let history = histories.snapshot(database_id)?;
    // A proposal opens only with the owner key. One sealed with the shared read
    // key, which every member could read, is declined.
    let Some((namespace, payload)) = opener.decode(entry) else {
        return Ok(Decision::Decline);
    };
    let Ok(intent) = parse_intent(&payload.value) else {
        return Ok(Decision::Decline);
    };
    let proposer = entry.header().node_key;
    let Ok(canon_key) = signed_history_materialize::canonical_record_key_from_joined(
        store,
        &namespace,
        &payload.record_key,
    ) else {
        return Ok(Decision::Decline);
    };
    let key = (namespace.clone(), canon_key);
    signed_history_materialize::reconcile_keys(store, &history, std::slice::from_ref(&key)).await?;
    let standing = Standing {
        role: history.grants().role_of(&proposer),
        winner: history
            .records()
            .get(&key)
            .filter(|record| !record.value.is_empty())
            .map(|record| (record.entry, record.creator)),
    };
    if !standing.allows(&intent.expected, &proposer) {
        return Ok(Decision::Decline);
    }
    let Ok(at) = signed_history_materialize::key_value(store, &key.0, &key.1) else {
        return Ok(Decision::Decline);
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
        return Ok(Decision::Decline);
    };
    let target = RecordTarget {
        schema: key.0.clone(),
        key: at,
        alternates: prepared.alternates,
    };
    if intent.mutation_type != MutationType::Delete
        && signed_history_materialize::check_shared_record_size(&target, &intent.fields).is_err()
    {
        return Ok(Decision::Decline);
    }
    let mut mutation = Mutation::with_uuid(
        uuid::Uuid::new_v4().to_string(),
        target,
        intent.fields,
        intent.mutation_type,
        expected,
    );
    mutation.writer = Some(proposer.to_hex());
    // The store validates the change (schema, field types, key shape) and
    // writes it, so the next proposal in this turn sees it.
    let plain = fold_db::storage::disk_backup::accepted::record_plain(&mutation, None, None, false)
        .map_err(|error| error.to_string())?;
    match store
        .mutation_manager()
        .write_mutations_receipt(vec![mutation])
        .await
    {
        Ok(_) => Ok(Decision::Accept(Ready {
            namespace: key.0,
            key: key.1,
            plain,
        })),
        Err(error) if about_the_proposal(&error) => Ok(Decision::Decline),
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
        let Some(role @ (Role::Write | Role::Submit)) = self.role else {
            return false;
        };
        match (expected, self.winner) {
            (Expect::Absent, None) => true,
            (Expect::Entry(Some(want)), Some((have, creator))) => {
                *want == have && (role == Role::Write || creator == *proposer)
            }
            _ => false,
        }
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

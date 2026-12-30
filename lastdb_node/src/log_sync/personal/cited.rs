//! The rows a database's store keeps about its signed entries.
//!
//! No node keeps the entries of a database. Its store keeps, as signed-log
//! rows under `share/`, what verifying later entries, deciding proposals and
//! answering the grant routes needs. A row about an entry another stream signed
//! commits in the transaction that writes the head row of that entry
//! (`incoming_kinds`); a row about an entry this device signs commits with the
//! entry in the spool ([`authored_rows`], [`accepted_rows`], `proposal`). After a
//! restart the rows, the head rows and the spool agree, and nothing is replayed.
//! An owner device and a member's replica keep the same rows, with two
//! differences: only an owner device keeps the inbox, and a member keeps decided
//! rows only for its own proposals.
//!
//! - `share/cited/creation`: the signed creation, which names the owner. It commits with
//!   the head row of the creation stream ([`keep_creation`], `member_creation`). Every store
//!   keeps it, the personal database's too.
//! - `share/cited/<hash>`: the header stub of an owner grant or of a member
//!   proposal: its position, the grant body, the proposal identity. Owner entries
//!   cite the creation, grants and proposals, and no other entry.
//! - `share/grant/<grantee>/<hash>`: each owner grant, with its `seq` and
//!   `time`. The rows rebuild the grant book (`mutation_log::GrantBook`).
//! - `share/inbox/<time>/<hash>`: an owner device only. A member proposal that
//!   no owner device decided yet, whole, by order value. The decision deletes it
//!   in its own commit, so a proposal is decided once.
//! - `share/decided/<hash>`: `published` or `not_accepted`.
//! - `share/mine/<mutation id>`: a member's own proposal, by idempotency key.
//! - `share/heads`: the owner's latest device heads.
//!
//! No row holds a relay list: no entry kind writes one since the `relays` kind was dropped,
//! and the snapshot format has no such row.

use std::collections::HashMap;

use disk_format::dto_store_replay::ShareStubRow;
use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStreamHead};
use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::SchemaError;
use mutation_log::{
    AcceptedMeta, BookGrant, DeviceHead, EntryId, GrantBody, Grantee, NodeKey, RecordPosition,
    SignedEntry, StreamId,
};

use super::Ctx;

mod codec;
mod read;
pub(super) use read::mine_rows;
pub(in crate::log_sync) use read::{
    creation, decided, grant_book, has_undecided_mine, heads, inbox, mine, named_grant,
};

/// The row of the signed creation.
pub(super) const CREATION: &str = crate::database_creation::CREATION_ROW;
/// The row of the owner's latest device heads.
const HEADS: &str = disk_format::kv::SIGNED_LOG_SHARE_HEADS;
const CITED: &str = disk_format::kv::SIGNED_LOG_SHARE_CITED_PREFIX;
const GRANTS: &str = disk_format::kv::SIGNED_LOG_SHARE_GRANT_PREFIX;
const DECIDED: &str = disk_format::kv::SIGNED_LOG_SHARE_DECIDED_PREFIX;
const INBOX: &str = disk_format::kv::SIGNED_LOG_SHARE_INBOX_PREFIX;
const MINE: &str = disk_format::kv::SIGNED_LOG_SHARE_MINE_PREFIX;
const PAGE: usize = 1000;

/// A proposal this member signed, by its idempotency key.
pub(in crate::log_sync) struct Mine {
    pub(in crate::log_sync) seq: u64,
    pub(in crate::log_sync) entry_id: EntryId,
    pub(in crate::log_sync) body_sha256: String,
}

/// What a later entry needs of an entry it cites.
struct Stub {
    time: u64,
    signer: NodeKey,
    stream: StreamId,
    owner: bool,
    grant: Option<GrantBody>,
    proposal: bool,
    /// `seq` of a grant entry, for the grant book.
    seq: Option<u64>,
    /// The signed `time` of a grant entry, for the grant book.
    grant_time: Option<u64>,
}

impl Stub {
    fn of(meta: &AcceptedMeta) -> Self {
        Self {
            time: meta.position.time,
            signer: meta.position.signer,
            stream: meta.position.stream,
            owner: meta.is_owner,
            grant: meta.grant_body.clone(),
            proposal: meta.proposal,
            seq: None,
            grant_time: None,
        }
    }

    /// The stub of an owner grant, with what the grant book needs of its header.
    fn of_grant(meta: &AcceptedMeta) -> Self {
        let header = meta.entry.as_ref().map(SignedEntry::header);
        Self {
            seq: header.map(|header| header.seq),
            grant_time: header.map(|header| header.time_ms),
            ..Self::of(meta)
        }
    }

    /// The book grant of a grant row whose key names `hash`.
    fn book_grant(self, hash: EntryId) -> Option<BookGrant> {
        let position = self.position();
        Some(BookGrant {
            entry_id: hash,
            position,
            seq: self.seq,
            time: self.grant_time,
            body: self.grant?,
        })
    }

    fn position(&self) -> RecordPosition {
        RecordPosition {
            time: self.time,
            signer: self.signer,
            stream: self.stream,
        }
    }

    fn meta(self) -> AcceptedMeta {
        AcceptedMeta {
            position: self.position(),
            is_owner: self.owner,
            grant_body: self.grant,
            proposal: self.proposal,
            entry: None,
        }
    }

    fn row(&self, key: String) -> Result<LogRow, String> {
        let wire = self.to_disk()?;
        let value =
            serde_json::to_vec(&wire).map_err(|_| "cannot encode a cited row".to_owned())?;
        Ok(LogRow {
            key,
            value: Some(value),
        })
    }
}

fn decode(bytes: &[u8]) -> Result<Stub, String> {
    let wire: ShareStubRow =
        serde_json::from_slice(bytes).map_err(|_| "a cited row of this database is not valid")?;
    Stub::from_disk(wire)
}

fn failed(error: &SchemaError) -> String {
    format!("the rows of a shared database could not be read: {error}")
}

/// The stub row of an entry that later entries may cite.
pub(super) fn cited_row(hash: &EntryId, meta: &AcceptedMeta) -> Result<LogRow, String> {
    Stub::of(meta).row(format!("{CITED}{}", hash.to_hex()))
}

/// The grant row of an owner grant.
pub(super) fn grant_row(hash: &EntryId, meta: &AcceptedMeta) -> Result<LogRow, String> {
    let grantee = match meta.grant_body.as_ref().map(|body| body.grantee) {
        Some(Grantee::Any) => "any".to_owned(),
        Some(Grantee::Member(key)) => key.to_hex(),
        None => return Err("a grant row needs a grant entry".into()),
    };
    Stub::of_grant(meta).row(format!("{GRANTS}{grantee}/{}", hash.to_hex()))
}

/// The key of the grant row of an owner grant this device signed.
pub(super) fn grant_key(entry: &SignedEntry) -> Result<String, String> {
    let meta = AcceptedMeta::of(entry.clone(), true);
    grant_row(&entry.id(), &meta).map(|row| row.key)
}

/// The two values of a decided row.
pub(in crate::log_sync) const PUBLISHED: &str = disk_format::kv::SHARE_DECIDED_PUBLISHED;
pub(in crate::log_sync) const NOT_ACCEPTED: &str = disk_format::kv::SHARE_DECIDED_NOT_ACCEPTED;

/// The row that names the owner's decision on a proposal of this node.
pub(super) fn decided_row(proposal: &EntryId, outcome: &str) -> LogRow {
    LogRow {
        key: format!("{DECIDED}{}", proposal.to_hex()),
        value: Some(outcome.as_bytes().to_vec()),
    }
}

/// The row of the signed creation.
pub(super) fn creation_row(creation: &SignedEntry) -> LogRow {
    LogRow {
        key: CREATION.to_owned(),
        value: Some(creation.frame().to_vec()),
    }
}

/// The row of the owner's latest device heads.
pub(super) fn heads_row(heads: &[DeviceHead]) -> Result<LogRow, String> {
    Ok(LogRow {
        key: HEADS.to_owned(),
        value: Some(
            serde_json::to_vec(&codec::heads_to_disk(heads))
                .map_err(|_| "cannot encode device heads")?,
        ),
    })
}

fn inbox_key(time: u64, hash: &EntryId) -> String {
    format!("{INBOX}{time:020}/{}", hash.to_hex())
}

/// The inbox row of a member proposal an owner device read and has not decided.
pub(super) fn inbox_row(proposal: &SignedEntry, hash: &EntryId) -> LogRow {
    LogRow {
        key: inbox_key(proposal.header().time_ms, hash),
        value: Some(proposal.frame().to_vec()),
    }
}

/// The row that takes a decided proposal out of the inbox.
pub(super) fn inbox_delete(time: u64, hash: &EntryId) -> LogRow {
    LogRow {
        key: inbox_key(time, hash),
        value: None,
    }
}

/// The row of a proposal this member signed under the idempotency key `mutation_id`.
fn mine_row(mutation_id: &str, mine: &Mine) -> Result<LogRow, String> {
    Ok(LogRow {
        key: format!("{MINE}{mutation_id}"),
        value: Some(
            serde_json::to_vec(&mine.to_disk()).map_err(|_| "cannot encode a proposal row")?,
        ),
    })
}

/// The rows a proposal this member signs (hash `hash`) commits with in the
/// replica's spool: its cited row, which this member's later reads of its own
/// stream need, and its row under the idempotency key `mutation_id`.
pub(in crate::log_sync) fn own_proposal_rows(
    proposal: &SignedEntry,
    hash: &EntryId,
    mutation_id: &str,
    mine: &Mine,
) -> Result<Vec<LogRow>, String> {
    let meta = AcceptedMeta::of(proposal.clone(), false);
    Ok(vec![cited_row(hash, &meta)?, mine_row(mutation_id, mine)?])
}

/// The rows an entry that an owner device signs (hash `hash`) leaves in the
/// owner's store: the rows a member replica keeps for the same entry. A grant
/// leaves its cited row and its grant row; a `heads` entry marks each proposal in
/// `declined` `not_accepted`, keeps its cited row, takes it out of the inbox and
/// keeps the device heads.
pub(in crate::log_sync) fn authored_rows(
    entry: &SignedEntry,
    hash: &EntryId,
    declined: &[SignedEntry],
) -> Result<Vec<LogRow>, String> {
    match entry {
        SignedEntry::Grant { .. } => {
            let meta = AcceptedMeta::of(entry.clone(), true);
            Ok(vec![cited_row(hash, &meta)?, grant_row(hash, &meta)?])
        }
        SignedEntry::Heads { body, .. } => {
            let mut rows = Vec::with_capacity(declined.len().saturating_mul(3) + 1);
            for proposal in declined {
                rows.extend(decision_rows(proposal, NOT_ACCEPTED)?);
            }
            rows.push(heads_row(&body.heads)?);
            Ok(rows)
        }
        _ => Ok(Vec::new()),
    }
}

/// The rows the owner write that accepts `proposal` stages with it: the
/// proposal's cited row, its decided row `published`, and its inbox row deleted.
pub(in crate::log_sync) fn accepted_rows(proposal: &SignedEntry) -> Result<Vec<LogRow>, String> {
    decision_rows(proposal, PUBLISHED)
}

fn decision_rows(proposal: &SignedEntry, outcome: &str) -> Result<Vec<LogRow>, String> {
    let hash = proposal.id();
    let meta = AcceptedMeta::of(proposal.clone(), false);
    Ok(vec![
        cited_row(&hash, &meta)?,
        decided_row(&hash, outcome),
        inbox_delete(proposal.header().time_ms, &hash),
    ])
}

/// Keep the creation of a database this node owns in its store, as a member replica
/// keeps it: the creation row and the head row of the creation stream commit in one
/// transaction. Writing it again changes nothing.
pub(in crate::log_sync) async fn keep_creation(
    store: &FoldDB,
    creation: &SignedEntry,
) -> Result<(), String> {
    let manager = store.mutation_manager();
    if manager
        .signed_log_row(CREATION)
        .await
        .map_err(|error| failed(&error))?
        .is_some()
    {
        return Ok(());
    }
    let header = creation.header();
    let stream = format!("{}:{}", header.signer.to_hex(), header.stream.to_hex());
    let hash = creation.id();
    let next = ReplayStreamHead {
        seq: header.seq,
        hash: hash.to_hex(),
        time_ms: header.time_ms,
        paused: false,
    };
    let rows = [creation_row(creation)];
    manager
        .write_replay_at_head(&stream, &next, manager.stage_signed_log_rows(&rows))
        .await
        .map_err(|error| format!("the creation of a database could not be kept: {error}"))?;
    Ok(())
}

/// The cited entries among `hashes` that this node holds, by hash. The creation
/// comes from the context; every other one from its row.
pub(super) async fn load(
    ctx: &Ctx<'_>,
    hashes: &[EntryId],
) -> Result<HashMap<EntryId, AcceptedMeta>, String> {
    let manager = ctx.store.mutation_manager();
    let wanted: Vec<EntryId> = hashes
        .iter()
        .filter(|hash| **hash != ctx.creation_entry_id)
        .copied()
        .collect();
    let found = manager
        .in_replay_read_scope(async {
            let mut found = Vec::with_capacity(wanted.len());
            for hash in &wanted {
                let key = format!("{CITED}{}", hash.to_hex());
                found.push((*hash, manager.signed_log_row(&key).await?));
            }
            Ok::<_, SchemaError>(found)
        })
        .await
        .map_err(|error| failed(&error))?;
    let mut metas = HashMap::with_capacity(found.len() + 1);
    metas.insert(ctx.creation_entry_id, ctx.creation.clone());
    for (hash, value) in found {
        if let Some(bytes) = value {
            metas.insert(hash, decode(&bytes)?.meta());
        }
    }
    Ok(metas)
}

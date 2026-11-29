//! The rows a shared database's store keeps about its signed entries.
//!
//! No node keeps the entries of a shared database. Its store keeps, as signed-log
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
//! - `share/cited/birth`: the signed birth, which names the owner. It commits with
//!   the head row of the birth stream ([`keep_owned_birth`], `member_birth`).
//! - `share/cited/<hash>`: the header stub of an owner grant or of a member
//!   proposal: its position, the grant body, the proposal identity. Owner entries
//!   cite the birth, grants and proposals, and no other entry.
//! - `share/grant/<grantee>/<hash>`: each owner grant, with its `writer_seq` and
//!   `authored_at_ms`. The rows rebuild the [`GrantBook`].
//! - `share/inbox/<lamport>/<hash>`: an owner device only. A member proposal that
//!   no owner device decided yet, whole, by order value. The decision deletes it
//!   in its own commit, so a proposal is decided once.
//! - `share/decided/<hash>`: `published` or `not_accepted`.
//! - `share/mine/<mutation id>`: a member's own proposal, by idempotency key.
//! - `share/relays` and `share/heads`: the owner's latest relay list and device
//!   heads.

use std::collections::{BTreeSet, HashMap};

use fold_db::fold_db_core::mutation_manager::{LogRow, ReplayStreamHead};
use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::SchemaError;
use mutation_log::{
    entry_hash, AcceptedMeta, BookGrant, DeviceHead, DeviceId, EntryHash, GrantBody, GrantBook,
    Grantee, IncorporatedFrom, NodeKey, RecordPosition, RelayUrl, SignedEntry,
};
use serde::{Deserialize, Serialize};

use super::Ctx;

/// The row of the signed birth.
pub(super) const BIRTH: &str = "share/cited/birth";
/// The row of the owner's relay list.
pub(super) const RELAYS: &str = "share/relays";
/// The row of the owner's latest device heads.
const HEADS: &str = "share/heads";
const CITED: &str = "share/cited/";
const GRANTS: &str = "share/grant/";
const DECIDED: &str = "share/decided/";
const INBOX: &str = "share/inbox/";
const MINE: &str = "share/mine/";
const PAGE: usize = 1000;

/// A proposal this member signed, by its idempotency key.
#[derive(Serialize, Deserialize)]
pub(in crate::log_sync) struct Mine {
    pub(in crate::log_sync) writer_seq: u64,
    pub(in crate::log_sync) entry_hash: EntryHash,
    pub(in crate::log_sync) body_sha256: String,
}

/// What a later entry needs of an entry it cites.
#[derive(Serialize, Deserialize)]
struct Stub {
    lamport: u64,
    node_key: NodeKey,
    device_id: DeviceId,
    publisher: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    grant: Option<GrantBody>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    proposal: Option<IncorporatedFrom>,
    /// `writer_seq` of a grant entry, for the grant book.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    writer_seq: Option<u64>,
    /// `authored_at_ms` of a grant entry, for the grant book.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    authored_at_ms: Option<u64>,
}

impl Stub {
    fn of(meta: &AcceptedMeta) -> Self {
        Self {
            lamport: meta.position.lamport,
            node_key: meta.position.node_key,
            device_id: meta.position.device_id,
            publisher: meta.is_publisher,
            grant: meta.grant_body.clone(),
            proposal: meta.proposal.clone(),
            writer_seq: None,
            authored_at_ms: None,
        }
    }

    /// The stub of an owner grant, with what the grant book needs of its header.
    fn of_grant(meta: &AcceptedMeta) -> Self {
        let header = meta.entry.as_ref().map(SignedEntry::header);
        Self {
            writer_seq: header.map(|header| header.writer_seq),
            authored_at_ms: header.map(|header| header.authored_at_ms),
            ..Self::of(meta)
        }
    }

    /// The book grant of a grant row whose key names `hash`.
    fn book_grant(self, hash: EntryHash) -> Option<BookGrant> {
        let position = self.position();
        Some(BookGrant {
            entry_hash: hash,
            position,
            writer_seq: self.writer_seq,
            authored_at_ms: self.authored_at_ms,
            body: self.grant?,
        })
    }

    fn position(&self) -> RecordPosition {
        RecordPosition {
            lamport: self.lamport,
            node_key: self.node_key,
            device_id: self.device_id,
        }
    }

    fn meta(self) -> AcceptedMeta {
        AcceptedMeta {
            position: self.position(),
            is_publisher: self.publisher,
            grant_body: self.grant,
            proposal: self.proposal,
            entry: None,
        }
    }

    fn row(&self, key: String) -> Result<LogRow, String> {
        let value = serde_json::to_vec(self).map_err(|_| "cannot encode a cited row".to_owned())?;
        Ok(LogRow {
            key,
            value: Some(value),
        })
    }
}

fn decode(bytes: &[u8]) -> Result<Stub, String> {
    serde_json::from_slice(bytes).map_err(|_| "a cited row of this database is not valid".into())
}

fn failed(error: &SchemaError) -> String {
    format!("the rows of a shared database could not be read: {error}")
}

/// The stub row of an entry that later entries may cite.
pub(super) fn cited_row(hash: &EntryHash, meta: &AcceptedMeta) -> Result<LogRow, String> {
    Stub::of(meta).row(format!("{CITED}{}", hash.to_hex()))
}

/// The grant row of an owner grant.
pub(super) fn grant_row(hash: &EntryHash, meta: &AcceptedMeta) -> Result<LogRow, String> {
    let grantee = match meta.grant_body.as_ref().map(|body| body.grantee) {
        Some(Grantee::Any) => "any".to_owned(),
        Some(Grantee::Member(key)) => key.to_hex(),
        None => return Err("a grant row needs a grant entry".into()),
    };
    Stub::of_grant(meta).row(format!("{GRANTS}{grantee}/{}", hash.to_hex()))
}

/// The row that names the owner's decision on a proposal of this node.
pub(super) fn decided_row(proposal: &EntryHash, outcome: &str) -> LogRow {
    LogRow {
        key: format!("{DECIDED}{}", proposal.to_hex()),
        value: Some(outcome.as_bytes().to_vec()),
    }
}

/// The row of the signed birth.
pub(super) fn birth_row(birth: &SignedEntry) -> Result<LogRow, String> {
    Ok(LogRow {
        key: BIRTH.to_owned(),
        value: Some(serde_json::to_vec(birth).map_err(|_| "cannot encode a birth")?),
    })
}

/// The row of the owner's relay list.
pub(super) fn relays_row(relays: &[RelayUrl]) -> Result<LogRow, String> {
    Ok(LogRow {
        key: RELAYS.to_owned(),
        value: Some(serde_json::to_vec(relays).map_err(|_| "cannot encode a relay list")?),
    })
}

/// The row of the owner's latest device heads.
pub(super) fn heads_row(heads: &[DeviceHead]) -> Result<LogRow, String> {
    Ok(LogRow {
        key: HEADS.to_owned(),
        value: Some(serde_json::to_vec(heads).map_err(|_| "cannot encode device heads")?),
    })
}

fn inbox_key(lamport: u64, hash: &EntryHash) -> String {
    format!("{INBOX}{lamport:020}/{}", hash.to_hex())
}

/// The inbox row of a member proposal an owner device read and has not decided.
pub(super) fn inbox_row(proposal: &SignedEntry, hash: &EntryHash) -> Result<LogRow, String> {
    Ok(LogRow {
        key: inbox_key(proposal.header().lamport, hash),
        value: Some(serde_json::to_vec(proposal).map_err(|_| "cannot encode a proposal")?),
    })
}

/// The row that takes a decided proposal out of the inbox.
pub(super) fn inbox_delete(lamport: u64, hash: &EntryHash) -> LogRow {
    LogRow {
        key: inbox_key(lamport, hash),
        value: None,
    }
}

/// The row of a proposal this member signed under the idempotency key `mutation_id`.
fn mine_row(mutation_id: &str, mine: &Mine) -> Result<LogRow, String> {
    Ok(LogRow {
        key: format!("{MINE}{mutation_id}"),
        value: Some(serde_json::to_vec(mine).map_err(|_| "cannot encode a proposal row")?),
    })
}

/// The rows a proposal this member signs (hash `hash`) commits with in the
/// replica's spool: its cited row, which this member's later reads of its own
/// stream need, and its row under the idempotency key `mutation_id`.
pub(in crate::log_sync) fn own_proposal_rows(
    proposal: &SignedEntry,
    hash: &EntryHash,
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
/// keeps the device heads; a relay list leaves the relay row.
pub(in crate::log_sync) fn authored_rows(
    entry: &SignedEntry,
    hash: &EntryHash,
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
                rows.extend(decision_rows(proposal, "not_accepted")?);
            }
            rows.push(heads_row(&body.publisher_heads)?);
            Ok(rows)
        }
        SignedEntry::Relays { body, .. } => Ok(vec![relays_row(&body.relays)?]),
        _ => Ok(Vec::new()),
    }
}

/// The rows the owner write that accepts `proposal` stages with it: the
/// proposal's cited row, its decided row `published`, and its inbox row deleted.
pub(in crate::log_sync) fn accepted_rows(proposal: &SignedEntry) -> Result<Vec<LogRow>, String> {
    decision_rows(proposal, "published")
}

fn decision_rows(proposal: &SignedEntry, outcome: &str) -> Result<Vec<LogRow>, String> {
    let hash = entry_hash(proposal).map_err(|error| error.to_string())?;
    let meta = AcceptedMeta::of(proposal.clone(), false);
    Ok(vec![
        cited_row(&hash, &meta)?,
        decided_row(&hash, outcome),
        inbox_delete(proposal.header().lamport, &hash),
    ])
}

/// Keep the birth of a shared database this node owns in its store, as a member
/// replica keeps it: the birth row and the head row of the birth stream commit in
/// one transaction. Writing it again changes nothing.
pub(in crate::log_sync) async fn keep_owned_birth(
    store: &FoldDB,
    birth: &SignedEntry,
) -> Result<(), String> {
    let manager = store.mutation_manager();
    if manager
        .signed_log_row(BIRTH)
        .await
        .map_err(|error| failed(&error))?
        .is_some()
    {
        return Ok(());
    }
    let header = birth.header();
    let stream = format!("{}:{}", header.node_key.to_hex(), header.device_id.to_hex());
    let hash = entry_hash(birth).map_err(|error| error.to_string())?;
    let next = ReplayStreamHead {
        seq: header.writer_seq,
        hash: hash.to_hex(),
        order: header.lamport,
        frozen: false,
    };
    let rows = [birth_row(birth)?];
    manager
        .write_replay_at_head(&stream, &next, manager.stage_signed_log_rows(&rows))
        .await
        .map_err(|error| format!("the birth of a shared database could not be kept: {error}"))?;
    Ok(())
}

/// The cited entries among `hashes` that this node holds, by hash. The birth
/// comes from the context; every other one from its row.
pub(super) async fn load(
    ctx: &Ctx<'_>,
    hashes: &[EntryHash],
) -> Result<HashMap<EntryHash, AcceptedMeta>, String> {
    let manager = ctx.store.mutation_manager();
    let wanted: Vec<EntryHash> = hashes
        .iter()
        .filter(|hash| **hash != ctx.birth_hash)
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
    metas.insert(ctx.birth_hash, ctx.birth.clone());
    for (hash, value) in found {
        if let Some(bytes) = value {
            metas.insert(hash, decode(&bytes)?.meta());
        }
    }
    Ok(metas)
}

/// The signed birth this store holds, once it learned it.
pub(in crate::log_sync) async fn birth(store: &FoldDB) -> Result<Option<SignedEntry>, String> {
    let Some(bytes) = store
        .mutation_manager()
        .signed_log_row(BIRTH)
        .await
        .map_err(|error| failed(&error))?
    else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| "the birth row of this database is not valid".into())
}

async fn grant_stubs(store: &FoldDB) -> Result<Vec<(EntryHash, Stub)>, String> {
    let manager = store.mutation_manager();
    let mut stubs = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = manager
            .signed_log_rows(GRANTS, after.as_deref(), PAGE)
            .await
            .map_err(|error| failed(&error))?;
        let full = page.len() == PAGE;
        for (key, value) in page {
            stubs.push((grant_hash(&key)?, decode(&value)?));
            after = Some(key);
        }
        if !full {
            return Ok(stubs);
        }
    }
}

/// The entry hash a grant row key `share/grant/<grantee>/<hash>` names.
fn grant_hash(key: &str) -> Result<EntryHash, String> {
    key.rsplit('/')
        .next()
        .and_then(|hex| EntryHash::from_hex(hex).ok())
        .ok_or_else(|| "a grant row key of this database is not valid".to_owned())
}

/// The grant book of the database, rebuilt from its grant rows.
pub(in crate::log_sync) async fn grant_book(store: &FoldDB) -> Result<GrantBook, String> {
    let stubs = grant_stubs(store).await?;
    Ok(GrantBook::from_grants(
        stubs
            .into_iter()
            .filter_map(|(hash, stub)| stub.book_grant(hash)),
    ))
}

/// The key (hex) of every member that any grant let propose. Their streams hold
/// the proposals that the owner's decisions cite.
pub(super) async fn proposers(store: &FoldDB) -> Result<BTreeSet<String>, String> {
    let book = grant_book(store).await?;
    Ok(book.proposers().iter().map(NodeKey::to_hex).collect())
}

async fn row(store: &FoldDB, key: &str) -> Result<Option<Vec<u8>>, String> {
    store
        .mutation_manager()
        .signed_log_row(key)
        .await
        .map_err(|error| failed(&error))
}

/// The undecided member proposals of an owner device's inbox, by order value.
pub(in crate::log_sync) async fn inbox(store: &FoldDB) -> Result<Vec<SignedEntry>, String> {
    let manager = store.mutation_manager();
    let mut found = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = manager
            .signed_log_rows(INBOX, after.as_deref(), PAGE)
            .await
            .map_err(|error| failed(&error))?;
        let full = page.len() == PAGE;
        for (key, value) in page {
            found.push(
                serde_json::from_slice(&value)
                    .map_err(|_| "an inbox row of this database is not valid".to_owned())?,
            );
            after = Some(key);
        }
        if !full {
            return Ok(found);
        }
    }
}

/// `published` or `not_accepted` for a decided proposal, `None` while it waits.
pub(in crate::log_sync) async fn decided(
    store: &FoldDB,
    proposal: &EntryHash,
) -> Result<Option<String>, String> {
    let value = row(store, &format!("{DECIDED}{}", proposal.to_hex())).await?;
    value
        .map(|bytes| String::from_utf8(bytes).map_err(|_| "a decided row is not valid".to_owned()))
        .transpose()
}

/// A proposal this member signed under the idempotency key `mutation_id`.
pub(in crate::log_sync) async fn mine(
    store: &FoldDB,
    mutation_id: &str,
) -> Result<Option<Mine>, String> {
    row(store, &format!("{MINE}{mutation_id}"))
        .await?
        .map(|bytes| {
            serde_json::from_slice(&bytes).map_err(|_| "a proposal row is not valid".to_owned())
        })
        .transpose()
}

/// The owner's latest relay list.
pub(in crate::log_sync) async fn relays(store: &FoldDB) -> Result<Vec<RelayUrl>, String> {
    row(store, RELAYS).await?.map_or(Ok(Vec::new()), |bytes| {
        serde_json::from_slice(&bytes).map_err(|_| "the relay row is not valid".to_owned())
    })
}

/// The owner's latest device heads.
pub(in crate::log_sync) async fn heads(store: &FoldDB) -> Result<Vec<DeviceHead>, String> {
    row(store, HEADS).await?.map_or(Ok(Vec::new()), |bytes| {
        serde_json::from_slice(&bytes).map_err(|_| "the heads row is not valid".to_owned())
    })
}

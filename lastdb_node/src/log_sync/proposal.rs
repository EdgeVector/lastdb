//! Member proposals: signed `data` entries with `stream = proposal`.
//!
//! A member changes a database it received only by a proposal. A proposal never
//! writes a record. The replica's store signs it as the next entry of this
//! device's stream and puts it in the replica's spool, in one commit with its
//! rows (`personal::cited`): its cited row and its row under the idempotency key.
//! The member's turn sends it (`personal::shared_send`). It cites the birth and
//! the newest grant to this member, so AcceptEntry can fold the grant window and
//! check that this key may propose. The owner decides each proposal once: it
//! incorporates it, or signs that it is not accepted. The replica keeps the
//! decision as a decided row when it reads the owner's entry.

mod parse;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use cloud_backup_protocol::Id;
use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::disk_backup::accepted::{LocalEntry, SignedLocal};
use mutation_log::{
    admit, author_data, data_record, entry_hash, AuthorCtx, DatabaseId, EntryHash, Grantee,
    NodeKey, Operation, SignedEntry, StreamKind,
};
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use parse::{canonicalize_proposed, envelope, parse, Proposed};

use super::chain_author::{head_of, AuthorIdentity};
use super::personal::cited::{self, Mine};
use crate::host::Host;
use crate::owner_seal::{seal_proposal, ProposalSlot};
use crate::registered_share::{self, RegisteredShare};

/// Share-write contribution failures, in the owner route's terms.
#[derive(Debug)]
pub(crate) enum ContributionError {
    /// The append was not confirmed locally (503, retry).
    Unavailable,
    /// This member's folded grant does not allow a proposal (403, final).
    Forbidden,
    /// The mutation document cannot be a proposal (400).
    Invalid,
    /// The same idempotency key named a different mutation (409).
    Conflict,
}

impl std::fmt::Display for ContributionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "shared mutation was not confirmed",
            Self::Forbidden => "this member cannot submit this shared mutation",
            Self::Invalid => "invalid shared mutation or schema definition",
            Self::Conflict => "the idempotency key names a different shared mutation",
        })
    }
}

type SubmitLocks = Mutex<HashMap<(PathBuf, String), Arc<tokio::sync::Mutex<()>>>>;

/// One submission of a database runs at a time, so one idempotency key signs once.
fn submit_lock(home: &Path, database_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: LazyLock<SubmitLocks> = LazyLock::new(|| Mutex::new(HashMap::new()));
    let mut locks = LOCKS.lock().unwrap_or_else(PoisonError::into_inner);
    Arc::clone(
        locks
            .entry((home.to_path_buf(), database_id.to_owned()))
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
    )
}

async fn replica(host: &Host, share: &RegisteredShare) -> Result<Arc<FoldDB>, ContributionError> {
    let id =
        Id::try_from(share.id.as_str().to_owned()).map_err(|_| ContributionError::Unavailable)?;
    registered_share::receiver_store(host, &id)
        .await
        .map_err(|_| ContributionError::Unavailable)
}

/// Name the expected record state by the stamp of the write that won the record
/// on the replica. The owner's store keeps the same stamp for it. A revision the
/// replica does not hold names no write, and the owner does not accept it.
async fn expected_stamp(store: &FoldDB, proposed: &Proposed) -> Result<Value, ContributionError> {
    let kind = proposed.expected.get("type").and_then(Value::as_str);
    if proposed.mutation_type == "create" && kind == Some("absent") {
        return Ok(proposed.expected.clone());
    }
    if !matches!(proposed.mutation_type.as_str(), "replace" | "delete") {
        return Err(ContributionError::Invalid);
    }
    let (Some("revision"), Some(revision)) = (
        kind,
        proposed.expected.get("revision").and_then(Value::as_str),
    ) else {
        return Err(ContributionError::Invalid);
    };
    let local = shared_record::read_revision(store, &proposed.namespace, &proposed.record_key)
        .await
        .map_err(|_| ContributionError::Unavailable)?;
    let stamp = if local.as_deref() == Some(revision) {
        let key = shared_record::key_value(store, &proposed.namespace, &proposed.record_key)
            .map_err(|_| ContributionError::Invalid)?;
        store
            .mutation_manager()
            .replay_winner_of(&proposed.namespace, &key)
            .await
            .map_err(|_| ContributionError::Unavailable)?
    } else {
        None
    };
    Ok(serde_json::json!({ "type": "stamp", "stamp": stamp }))
}

/// Sign the proposal for `mutation_id` into the replica's spool, or find the one
/// already signed. Returns its `writer_seq`, the submission sequence.
pub(crate) async fn submit(
    host: &Host,
    share: &RegisteredShare,
    mutation_id: &uuid::Uuid,
    body: &[u8],
) -> Result<u64, ContributionError> {
    let database_id = share.id.as_str();
    let mut proposed = parse(body)?;
    let digest = hex_digest(body);
    let lock = submit_lock(&host.home, database_id);
    let _guard = lock.lock().await;
    let store = replica(host, share).await?;
    let key = mutation_id.to_string();
    if let Some(done) = cited::mine(&store, &key)
        .await
        .map_err(|_| ContributionError::Unavailable)?
    {
        return if done.body_sha256 == digest {
            Ok(done.writer_seq)
        } else {
            Err(ContributionError::Conflict)
        };
    }
    let birth = cited::birth(&store)
        .await
        .map_err(|_| ContributionError::Unavailable)?
        .ok_or(ContributionError::Unavailable)?;
    // The replica's author: the one author of this database on this node. It signs no record
    // write here, and its identity signs the proposal.
    let author = crate::database_author::of(&host.home, database_id)
        .ok_or(ContributionError::Unavailable)?;
    let identity = author.identity();
    let book = cited::grant_book(&store)
        .await
        .map_err(|_| ContributionError::Unavailable)?;
    let owner = birth.header().node_key;
    let now = super::chain_grant::now_ms();
    if admit(
        &identity.node_key,
        Some(&owner),
        book.state(),
        now,
        Operation::Propose,
    )
    .is_err()
    {
        return Err(ContributionError::Forbidden);
    }
    let grant = book
        .latest_for(Grantee::Member(identity.node_key))
        .ok_or(ContributionError::Forbidden)?;
    canonicalize_proposed(&store, &mut proposed)?;
    let expected = expected_stamp(&store, &proposed).await?;
    let value = envelope(&proposed, expected)?;
    let draft = Draft {
        database: DatabaseId::from_hex(database_id).map_err(|_| ContributionError::Unavailable)?,
        owner: birth.header().node_key,
        birth: (
            entry_hash(&birth).map_err(|_| ContributionError::Unavailable)?,
            birth.header().lamport,
        ),
        grant,
        namespace: &proposed.namespace,
        record_key: &proposed.record_key,
        value: &value,
        mutation_id: &key,
        digest: &digest,
    };
    let at_least = draft.birth.1.max(grant.1).saturating_add(1);
    let sign = |previous: Option<&LocalEntry>, order: u64| draft.sign(identity, previous, order);
    // The engine's commit future is large; keep it off the caller's stack.
    let appended = Box::pin(
        store
            .mutation_manager()
            .append_log_entry("proposal", at_least, sign),
    )
    .await
    .map_err(|error| {
        tracing::warn!(target: "lastdbd::log_sync", %error, "a proposal was not committed");
        ContributionError::Unavailable
    })?;
    let status = store.db_ops().native_runtime().accepted_status();
    super::publish_state::note_pending(database_id, status.head.saturating_sub(status.acked));
    super::wake::wake_loop();
    Ok(appended.seq)
}

/// What a proposal says, before the store gives it its place in this device's stream.
struct Draft<'a> {
    database: DatabaseId,
    owner: NodeKey,
    /// Hash and order value of the birth, and of the newest grant to this member.
    birth: (EntryHash, u64),
    grant: (EntryHash, u64),
    namespace: &'a str,
    record_key: &'a str,
    value: &'a [u8],
    mutation_id: &'a str,
    digest: &'a str,
}

impl Draft<'_> {
    /// Seal and sign the proposal as the entry after `previous`, at order value
    /// `order`, with the rows that commit with it.
    fn sign(
        &self,
        identity: &AuthorIdentity,
        previous: Option<&LocalEntry>,
        order: u64,
    ) -> Result<(SignedLocal, Vec<LogRow>), String> {
        let stream_head = head_of(previous).map_err(|()| "a stream head has a bad hash")?;
        let mut ctx = AuthorCtx {
            database_id: self.database,
            node_key: identity.node_key,
            device_id: identity.device_id,
            stream_head,
            seen_heads: Vec::new(),
            seen_lamports: Vec::new(),
            authored_at_ms: order,
        };
        ctx.cite(self.birth.0, self.birth.1);
        ctx.cite(self.grant.0, self.grant.1);
        // Sealed to the owner, not with the shared read key: no other member may
        // read a proposal before the owner decides it.
        let slot = ProposalSlot {
            database: self.database,
            owner: self.owner,
            node_key: ctx.node_key,
            device_id: ctx.device_id,
            writer_seq: ctx.next_writer_seq(),
        };
        let record = data_record(
            StreamKind::Proposal,
            self.namespace,
            self.record_key,
            self.value,
        );
        let body = seal_proposal(&slot, record).map_err(|_| "the proposal could not be sealed")?;
        let entry = author_data(&ctx, &identity.signing_key, body)
            .map_err(|_| "the proposal could not be signed")?;
        if entry.header().lamport != order {
            return Err("the proposal's order value is not the one the store gave".to_owned());
        }
        let hash = entry_hash(&entry).map_err(|_| "the proposal has no hash")?;
        let mine = Mine {
            writer_seq: entry.header().writer_seq,
            entry_hash: hash,
            body_sha256: self.digest.to_owned(),
        };
        let rows = cited::own_proposal_rows(&entry, &hash, self.mutation_id, &mine)?;
        let signed = SignedLocal {
            entry: encode(&entry)?,
            hash: hash.to_hex(),
        };
        Ok((signed, rows))
    }
}

fn encode(entry: &SignedEntry) -> Result<Vec<u8>, String> {
    serde_json::to_vec(entry).map_err(|_| "cannot encode a signed entry".to_owned())
}

pub(super) fn hex_digest(bytes: &[u8]) -> String {
    app_identity_crypto::hex_lower(&Sha256::digest(bytes))
}

/// `submitted`, `published`, `not_accepted`, or `unknown`, from the replica's rows.
///
/// `published`: an owner data entry cites the proposal in `incorporated_from`.
/// `not_accepted`: an owner `heads` entry cites it. Both are final. `submitted`:
/// the owner has not decided, or its decision has not been read yet.
pub(crate) async fn status(
    host: &Host,
    share: &RegisteredShare,
    mutation_id: &uuid::Uuid,
) -> Result<&'static str, ContributionError> {
    let store = replica(host, share).await?;
    let Some(done) = cited::mine(&store, &mutation_id.to_string())
        .await
        .map_err(|_| ContributionError::Unavailable)?
    else {
        return Ok("unknown");
    };
    let decided = cited::decided(&store, &done.entry_hash)
        .await
        .map_err(|_| ContributionError::Unavailable)?;
    Ok(match decided.as_deref() {
        Some("published") => "published",
        Some("not_accepted") => "not_accepted",
        _ => "submitted",
    })
}

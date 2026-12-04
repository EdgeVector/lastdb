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
//!
//! Before it signs a proposal, the member's device runs the record rule the
//! owner will run (`rule`), on what its own replica holds. A proposal the owner
//! would not accept is refused with the reason: nothing is signed and nothing
//! is sent. A proposal that passes can still end `not_accepted`, because the
//! record can change before the owner decides.

mod parse;
pub(super) mod rule;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::disk_backup::accepted::{LocalEntry, SignedLocal};
use mutation_log::{
    admit, author_data, data_record, entry_hash, AuthorCtx, DatabaseId, EntryHash, GrantBook,
    Grantee, NodeKey, Operation, SignedEntry, StreamKind,
};
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use parse::{canonicalize_proposed, envelope, parse, Proposed};
use rule::{Expect, Live, Refusal};

use super::chain_author::{head_of, AuthorIdentity};
use super::personal::cited::{self, Mine};
use crate::host::Host;
use crate::owner_seal::{seal_proposal, ProposalSlot};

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
    /// The record rule: this member holds `submit` and another node created
    /// the record (403, final). Nothing was signed.
    NotCreator,
    /// The record rule: the record is not in the state the change expects
    /// (409, final for this change). Nothing was signed.
    ExpectedState,
}

impl std::fmt::Display for ContributionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "shared mutation was not confirmed",
            Self::Forbidden => "this member cannot submit this shared mutation",
            Self::Invalid => "invalid shared mutation or schema definition",
            Self::Conflict => "the idempotency key names a different shared mutation",
            Self::NotCreator => {
                "this member holds submit and may change only a record it created; \
                 another node created this record"
            }
            Self::ExpectedState => "the record is not in the state this change expects",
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

/// The open store of the database `database_id` on this node, as a request sees it.
fn replica(host: &Host, database_id: &str) -> Result<Arc<FoldDB>, ContributionError> {
    match host.databases.find(database_id) {
        Some(Ok(database)) => Ok(Arc::clone(&database.store)),
        Some(Err(_)) | None => Err(ContributionError::Unavailable),
    }
}

/// The state the proposal expects and the live record, from the replica. A
/// revision names the stamp of the write that won the record on the replica;
/// the owner's store keeps the same stamp for it. A revision the replica does
/// not hold names no write, and the owner would not accept it.
async fn expected_state(
    store: &FoldDB,
    proposed: &Proposed,
    owner: &NodeKey,
) -> Result<(Expect, Option<Live>), ContributionError> {
    let (namespace, record_key) = (&proposed.namespace, &proposed.record_key);
    let create = proposed.mutation_type == "create";
    let live = match shared_record::key_value(store, namespace, record_key) {
        Ok(at) => rule::live(store, namespace, record_key, &at, owner)
            .await
            .map_err(|_| ContributionError::Unavailable)?,
        // A replica that holds no schema yet holds no record.
        Err(_) if create => None,
        Err(_) => return Err(ContributionError::Unavailable),
    };
    if create {
        return Ok((Expect::Absent, live));
    }
    let revision = proposed.expected.get("revision").and_then(Value::as_str);
    let expected = match &live {
        Some(live) if revision == Some(live.revision.as_str()) => live.as_expected(),
        _ => Expect::Stamp(None),
    };
    Ok((expected, live))
}

/// The expected state as the signed proposal names it.
fn expected_value(proposed: &Proposed, expected: &Expect) -> Value {
    match expected {
        Expect::Absent => proposed.expected.clone(),
        Expect::Stamp(stamp) => serde_json::json!({ "type": "stamp", "stamp": stamp }),
    }
}

/// Run the owner's record rule on this member's own proposal, from the replica.
fn predict(
    book: &GrantBook,
    proposer: &NodeKey,
    now: u64,
    expected: &Expect,
    live: Option<&Live>,
) -> Result<(), ContributionError> {
    rule::check(book, proposer, now, expected, live).map_err(|refusal| match refusal {
        Refusal::Role => ContributionError::Forbidden,
        Refusal::NotCreator => ContributionError::NotCreator,
        Refusal::ExpectedState => ContributionError::ExpectedState,
    })
}

/// Sign the proposal for `mutation_id` into the replica's spool, or find the one
/// already signed. Returns its `writer_seq`, the submission sequence.
pub(crate) async fn submit(
    host: &Host,
    database_id: &str,
    mutation_id: &uuid::Uuid,
    body: &[u8],
) -> Result<u64, ContributionError> {
    let mut proposed = parse(body)?;
    let digest = hex_digest(body);
    let lock = submit_lock(&host.home, database_id);
    let _guard = lock.lock().await;
    let store = replica(host, database_id)?;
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
    let max_order = now.saturating_add(crate::database_author::MAX_MEMBER_CLIENT_FUTURE_SKEW_MS);
    let (grant_hash, grant_lamport, grant_until_ms) = book
        .propose_grant_for_bounded(Grantee::Member(identity.node_key), now, max_order)
        .ok_or(ContributionError::Forbidden)?;
    canonicalize_proposed(&store, &mut proposed)?;
    let (expected, live) = expected_state(&store, &proposed, &owner).await?;
    predict(&book, &identity.node_key, now, &expected, live.as_ref())?;
    let value = envelope(&proposed, expected_value(&proposed, &expected))?;
    let draft = Draft {
        database: DatabaseId::from_hex(database_id).map_err(|_| ContributionError::Unavailable)?,
        owner,
        birth: (
            entry_hash(&birth).map_err(|_| ContributionError::Unavailable)?,
            birth.header().lamport,
        ),
        grant: (grant_hash, grant_lamport),
        grant_until_ms,
        namespace: &proposed.namespace,
        record_key: &proposed.record_key,
        value: &value,
        mutation_id: &key,
        digest: &digest,
    };
    let seq = append_proposal(&store, identity, &draft).await?;
    let status = store.db_ops().native_runtime().accepted_status();
    super::publish_state::note_pending(database_id, status.head.saturating_sub(status.acked));
    super::wake::wake_loop(database_id);
    Ok(seq)
}

async fn append_proposal(
    store: &Arc<FoldDB>,
    identity: &AuthorIdentity,
    draft: &Draft<'_>,
) -> Result<u64, ContributionError> {
    let at_least = draft.birth.1.max(draft.grant.1).saturating_add(1);
    if at_least >= draft.grant_until_ms {
        return Err(ContributionError::Forbidden);
    }
    let max_order = || {
        fold_db::clock::unix_millis()
            .saturating_add(crate::database_author::MAX_MEMBER_CLIENT_FUTURE_SKEW_MS)
    };
    if at_least > max_order() {
        tracing::warn!(
            target: "lastdbd::log_sync",
            at_least,
            "refusing proposal whose order floor exceeds the relay future skew ceiling"
        );
        return Err(ContributionError::Unavailable);
    }
    let expired = std::sync::atomic::AtomicBool::new(false);
    let sign = |previous: Option<&LocalEntry>, order: u64| {
        if order >= draft.grant_until_ms {
            expired.store(true, std::sync::atomic::Ordering::Release);
            return Err("the proposal's order value is past the cited grant's expiry".to_owned());
        }
        if order > max_order() {
            return Err(
                "the proposal's order value is too far ahead of local wall clock time for the relay"
                    .to_owned(),
            );
        }
        draft.sign(identity, previous, order)
    };
    // The engine's commit future is large; keep it off the caller's stack.
    let appended = Box::pin(
        store
            .mutation_manager()
            .append_log_entry("proposal", at_least, sign),
    )
    .await
    .map_err(|error| {
        if expired.load(std::sync::atomic::Ordering::Acquire) {
            return ContributionError::Forbidden;
        }
        tracing::warn!(target: "lastdbd::log_sync", %error, "a proposal was not committed");
        ContributionError::Unavailable
    })?;
    Ok(appended.seq)
}

/// What a proposal says, before the store gives it its place in this device's stream.
struct Draft<'a> {
    database: DatabaseId,
    owner: NodeKey,
    /// Hash and order value of the birth, and of the qualifying propose grant to this member.
    birth: (EntryHash, u64),
    grant: (EntryHash, u64),
    /// Expiry (`until_ms`) of `grant`; the signed order value must stay strictly below it.
    grant_until_ms: u64,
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
        if order >= self.grant_until_ms {
            return Err("the proposal's order value is past the cited grant's expiry".to_owned());
        }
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

/// `pending`, `published`, `not_accepted`, or `unknown`, from the rows of the store.
///
/// `published`: an owner data entry cites the proposal in `incorporated_from`.
/// `not_accepted`: an owner `heads` entry cites it. Both are final. `pending`:
/// the owner has not decided, or its decision has not been read yet. `unknown`: this
/// node signed no proposal under that id. Every database answers by these lines.
pub(crate) async fn status(
    host: &Host,
    database_id: &str,
    mutation_id: &uuid::Uuid,
) -> Result<&'static str, ContributionError> {
    let store = replica(host, database_id)?;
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
        _ => "pending",
    })
}

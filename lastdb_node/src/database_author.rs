//! The author of the entries of a database that captures its writes: it seals
//! and signs a write when the store commits it.
//!
//! Every store that captures its writes for the signed log has one author of
//! this one type, whichever database it is. The store makes each captured write,
//! in the transaction that commits it, the next entry of this device's stream,
//! and asks the author for the two things it cannot do itself: seal bytes with
//! the database read key, and sign the entry with the node key. The entry is
//! final from the commit on. The sender sends its bytes.
//!
//! The author signs a record write only on a device of the owner: the node whose
//! key signed the creation. It asks `mutation_log::admit`, the rule the relays
//! apply to the same entry. On any other node the store changes only by the
//! owner's entries, and the node proposes a change instead (`log_sync::proposal`,
//! which signs the proposal with this author's identity).
//!
//! Everything here comes from the node seed, the device id, the read key and the
//! owner's key, so the host can make the author before it opens the store.
//!
//! A database keeps no history beside the store: the store holds its records,
//! their stamps, its head rows and its signed-log rows (`log_sync`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use fold_db::storage::disk_backup::accepted::{CaptureAuthor, LocalEntry, SignedLocal};
use mutation_log::{
    admit, author_data, AuthorCtx, DataBody, DatabaseId, EntryId, GrantState, Hex32, NodeKey,
    Operation, SignedEntry, StreamHead, StreamKind, TIME_LIMIT,
};
use zeroize::Zeroizing;

use crate::author_identity::AuthorIdentity;
use crate::personal_seal::Sealer;

const NO_CREATION: &str = "this database has no signed creation on this node; sync first";
const NOT_OWNER: &str = "this node may not publish records in this database";

mod member;
mod pause;
mod resign;
pub(crate) use member::{MemberWrite, MAX_MEMBER_CLIENT_FUTURE_SKEW_MS};
#[cfg(feature = "proof-future-label")]
pub(crate) use pause::proof_raise_needs;
pub(crate) use pause::refusal as paused_refusal;
pub(crate) use resign::{can_resign, Moved};
type Creation = (EntryId, u64);

/// Seals and signs captured writes for a specific database and device.
pub(crate) struct DatabaseAuthor {
    database: DatabaseId,
    identity: AuthorIdentity,
    device_hex: String,
    sealer: Sealer,
    /// The node key that signed the creation: the owner of the database.
    owner: NodeKey,
    /// Every entry cites the creation: its hash and order value. A second device of
    /// the owner learns it from the relay, so it can be set after the store opens.
    creation: OnceLock<Creation>,
    /// The signed creation of a shared database this node minted.
    creation_entry: Option<SignedEntry>,
    /// Whether the database waits for a newer LastDB, as last derived (`pause`).
    pause: pause::Pause,
}

type Authors = Mutex<HashMap<(PathBuf, String), Arc<DatabaseAuthor>>>;

/// The author of every database this process opened that captures its writes, by home and
/// database id.
fn authors() -> &'static Authors {
    static AUTHORS: OnceLock<Authors> = OnceLock::new();
    AUTHORS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The author of the database `database_id`, when its store is open and captures its writes.
pub(crate) fn of(home: &Path, database_id: &str) -> Option<Arc<DatabaseAuthor>> {
    authors()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&(home.to_path_buf(), database_id.to_owned()))
        .cloned()
}

impl DatabaseAuthor {
    /// Put the author in the table of this process, under its home and database id.
    fn registered(self, home: &Path) -> Arc<Self> {
        let author = Arc::new(self);
        authors()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                (home.to_path_buf(), author.database.to_hex()),
                Arc::clone(&author),
            );
        author
    }

    /// The author of the database `database_id` that this node received, sealing with its
    /// read key. `owner` is the key the registration names as the signer of the creation. Its
    /// creation is bound from persisted `cited::creation` when opening an existing store or once
    /// learned from the relay.
    pub(crate) fn of_received(
        home: &Path,
        node_seed: &[u8; 32],
        database_id: &str,
        read_key: Zeroizing<[u8; 32]>,
        owner: NodeKey,
    ) -> Result<Arc<Self>, String> {
        let identity = AuthorIdentity::of_home(home, node_seed)?;
        let database =
            DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex".to_owned())?;
        let author = Self {
            database,
            device_hex: identity.stream.to_hex(),
            sealer: Sealer::for_read_key(database, read_key),
            owner,
            creation: OnceLock::new(),
            creation_entry: None,
            pause: pause::Pause::default(),
            identity,
        };
        Ok(author.registered(home))
    }

    /// The author of a database this node owns (the default database or another owned
    /// database), sealing with its read key and registered for the sync code. The creation of
    /// the default database comes from the node seed; the creation of any other owned database
    /// is loaded from `creation.json` when this device created it, or bound once pulled from the
    /// relay when this device joined by id (see [`Self::bind_creation`]).
    pub(crate) fn of_owned(
        home: &Path,
        node_seed: &[u8; 32],
        database_id: &str,
        read_key: Zeroizing<[u8; 32]>,
    ) -> Result<Arc<Self>, String> {
        let identity = AuthorIdentity::of_home(home, node_seed)?;
        let database =
            DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex".to_owned())?;
        let known = OnceLock::new();
        let (creation_entry, owner) =
            if database_id == crate::personal_identity::database_id(node_seed) {
                let (entry, creation, creation_entry_id) =
                    crate::database_creation::personal(node_seed, &identity)?;
                let _ = known.set((creation_entry_id, creation.position.time));
                let owner = entry.header().signer;
                (Some(entry), owner)
            } else {
                let creation_entry = match crate::database_creation::load(home, database_id)? {
                    Some(material) => {
                        let (entry, hash) =
                            crate::database_creation::owned(&material, database_id, &identity)?;
                        let _ = known.set((hash, entry.header().time_ms));
                        Some(entry)
                    }
                    None => None,
                };
                // The database is in this node's registry of databases it made or joined as an
                // owner. The sync engine refuses a creation that another key signed.
                (creation_entry, identity.signer)
            };
        let author = Self {
            database,
            device_hex: identity.stream.to_hex(),
            sealer: Sealer::for_read_key(database, read_key),
            owner,
            creation: known,
            creation_entry,
            pause: pause::Pause::default(),
            identity,
        };
        Ok(author.registered(home))
    }

    /// The key and device that sign what this node authors in the database: a record write
    /// on a device of the owner, a proposal on any other node.
    pub(crate) fn identity(&self) -> &AuthorIdentity {
        &self.identity
    }

    /// Whether this node may send what a captured write becomes: an entry of a log segment
    /// of this device's stream. `admit` gives that to the owner alone, whatever the grants
    /// say and at any time, so no grant is read here.
    fn admitted(&self) -> Result<(), String> {
        if self.admits(&GrantState::empty(), 0, Operation::DepositSegment) {
            Ok(())
        } else {
            Err(NOT_OWNER.to_owned())
        }
    }

    /// Whether `admit` lets this node do `operation` at `at_ms` in the database, with the
    /// grants `grants`. The creation names the owner; `admit` reads it as the owner's grant.
    pub(crate) fn admits(&self, grants: &GrantState, at_ms: u64, operation: Operation<'_>) -> bool {
        let node = self.identity.signer;
        admit(&node, Some(&self.owner), grants, at_ms, operation).is_ok()
    }

    /// Whether this node may write records directly in the database: what `admit` answers.
    pub(crate) fn writes_directly(&self) -> bool {
        self.admitted().is_ok()
    }

    /// The signed creation of a shared database this device minted.
    pub(crate) fn creation_entry(&self) -> Option<&SignedEntry> {
        self.creation_entry.as_ref()
    }

    /// The creation that every entry cites, once it is known.
    pub(crate) fn creation(&self) -> Option<(EntryId, u64)> {
        self.creation.get().copied()
    }

    /// Set the creation a second device of the owner pulled. A creation already set stays.
    pub(crate) fn bind_creation(&self, hash: EntryId, order: u64) {
        let _ = self.creation.set((hash, order));
    }

    /// Bind a verified signed creation entry onto this author after checking its owner.
    pub(crate) fn bind_creation_entry(&self, creation: &SignedEntry) -> Result<(), String> {
        if creation.header().signer != self.owner {
            return Err("the creation of this database does not name its owner".into());
        }
        let hash = creation.id();
        self.bind_creation(hash, creation.header().time_ms);
        Ok(())
    }
}

impl CaptureAuthor for DatabaseAuthor {
    fn device(&self) -> &str {
        &self.device_hex
    }

    fn min_order_floor(&self, note: Option<&[u8]>) -> Option<u64> {
        let creation_order = self.creation().map(|(_, order)| order);
        let note_order = self.note_order_floor(note);
        match (creation_order, note_order) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }

    fn seal_file(&self, seq: u64, plain: &[u8]) -> Result<Vec<u8>, String> {
        // Authorization is decided before capture (`write_path` / `admit`).
        self.sealer
            .seal(self.identity.signer, self.identity.stream, seq, plain)
    }

    fn sign(
        &self,
        previous: Option<&LocalEntry>,
        order: u64,
        body: &[u8],
        file_sha256: Option<&str>,
        note: Option<&[u8]>,
    ) -> Result<SignedLocal, String> {
        self.refuse_paused()?;
        let (creation_entry_id, creation_order) = self.creation().ok_or(NO_CREATION)?;
        if order >= TIME_LIMIT {
            return Err("the order value of a write is at or past the time limit".into());
        }
        let head = match previous {
            Some(held) => Some(StreamHead {
                entry_id: EntryId::from_hex(&held.hash)
                    .map_err(|_| "the entry before this one has a bad hash".to_owned())?,
                seq: held.seq,
                time: held.time,
            }),
            None => None,
        };
        let file = match file_sha256 {
            Some(sha256) => {
                Some(Hex32::from_hex(sha256).map_err(|_| "a file digest is not hex".to_owned())?)
            }
            None => None,
        };
        let mut author = AuthorCtx {
            database_id: self.database,
            signer: self.identity.signer,
            stream: self.identity.stream,
            stream_head: head,
            seen: vec![creation_entry_id],
            seen_times: vec![creation_order],
            time: order,
        };
        let from = self.cite_write_authority(&mut author, order, note)?;
        let entry = sign_direct(&author, &self.identity, &self.sealer, body, file, from)?;
        // The store stamped the write with this order value. An entry that could
        // only be signed under a higher one would disagree with its own record.
        if entry.header().time_ms != order {
            return Err("the order value of a write is not above the entry before it".into());
        }
        let hash = entry.id();
        Ok(SignedLocal {
            entry: entry.frame().to_vec(),
            hash: hash.to_hex(),
        })
    }
}

/// The `log_note` of an owner write that accepts a member proposal. The entry
/// cites the proposal and names it in `incorporated_from`, so the acceptance is
/// signed in the commit that writes the change.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct Acceptance {
    pub(crate) proposal: EntryId,
    pub(crate) time: u64,
}

impl Acceptance {
    pub(crate) fn encode(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(self).map_err(|_| "cannot encode an acceptance".to_owned())
    }

    fn decode(bytes: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(bytes).map_err(|_| "the note of a write is not an acceptance".into())
    }
}

/// Seal an accepted write at its exact stream position and sign the database envelope.
/// A owner decision may identify the proposal it incorporates.
pub(crate) fn sign_direct(
    ctx: &AuthorCtx,
    identity: &AuthorIdentity,
    sealer: &Sealer,
    plain: &[u8],
    file: Option<Hex32>,
    incorporated_from: Option<EntryId>,
) -> Result<mutation_log::SignedEntry, String> {
    let seq = ctx
        .stream_head
        .map_or(Some(1), |head| head.seq.checked_add(1))
        .ok_or("the device stream sequence is exhausted")?;
    let body = DataBody {
        stream: StreamKind::Direct,
        payload: sealer.seal(ctx.signer, ctx.stream, seq, plain)?,
        file,
        incorporated_from,
    };
    // A proof build signs the write as a newer LastDB would when the proof asked for it.
    #[cfg(feature = "proof-future-label")]
    if pause::proof_needs_raised() {
        return mutation_log::author_data_as_newer(ctx, &identity.signing_key, body)
            .map_err(|error| error.to_string());
    }
    author_data(ctx, &identity.signing_key, body).map_err(|error| error.to_string())
}

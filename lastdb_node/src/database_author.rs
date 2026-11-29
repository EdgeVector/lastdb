//! The author of the entries of a database that captures its writes: it seals
//! and signs a write when the store commits it.
//!
//! The store of the personal database, and the store of each shared database
//! this node owns, captures every write for the signed log. It makes each one,
//! in the transaction that commits it, the next entry of this device's stream,
//! and asks this author for the two things it cannot do itself: seal bytes with
//! the database read key, and sign the entry with the node key. The entry is
//! final from the commit on. The sender sends its bytes.
//!
//! Everything here comes from the node seed, the device id and (for a shared
//! database) the birth material, so the host can make the author before it
//! opens the store.
//!
//! A shared database keeps an in-memory history of its signed entries beside
//! the store (`log_sync`). The author of a shared database keeps the bytes of
//! each entry it signs until the sync code takes them into that history after
//! the commit, so the node never reads its own log back to learn what it wrote.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use fold_db::storage::disk_backup::accepted::{CaptureAuthor, LocalEntry, SignedLocal};
use mutation_log::{
    author_data, entry_hash, AuthorCtx, DataBody, DatabaseId, EntryHash, Hex32, MutationFileRef,
    SignedEntry, StreamHead, StreamKind, LAMPORT_LIMIT, SEALED_NAMESPACE,
};
use zeroize::Zeroizing;

use crate::author_identity::AuthorIdentity;
use crate::personal_seal::Sealer;

const NO_BIRTH: &str = "this database has no signed birth on this node; sync first";

/// Seals and signs captured writes for a specific database and device.
pub(crate) struct DatabaseAuthor {
    database: DatabaseId,
    identity: AuthorIdentity,
    device_hex: String,
    sealer: Sealer,
    /// Every entry cites the birth: its hash and order value. A second device of
    /// the owner learns it from the relay, so it can be set after the store opens.
    birth: OnceLock<(EntryHash, u64)>,
    /// The signed birth of a shared database this node minted.
    birth_entry: Option<SignedEntry>,
    /// A shared database only: the bytes of each entry signed and not yet taken,
    /// by sequence number. A commit that failed leaves its entry here until the
    /// next entry at that sequence replaces it.
    signed: Option<Mutex<BTreeMap<u64, Vec<u8>>>>,
}

type Authors = Mutex<HashMap<(PathBuf, String), Arc<DatabaseAuthor>>>;

/// The authors of the shared databases this process opened, by home and database id.
fn authors() -> &'static Authors {
    static AUTHORS: OnceLock<Authors> = OnceLock::new();
    AUTHORS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The author of a shared database this node owns, when its store is open.
pub(crate) fn owned(home: &Path, database_id: &str) -> Option<Arc<DatabaseAuthor>> {
    authors()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&(home.to_path_buf(), database_id.to_owned()))
        .cloned()
}

impl DatabaseAuthor {
    /// The author for the home with this node seed. The first call makes the device id.
    pub(crate) fn of_home(home: &Path, node_seed: &[u8; 32]) -> Result<Self, String> {
        let identity = AuthorIdentity::of_home(home, node_seed)?;
        let database_id = crate::personal_identity::database_id(node_seed);
        let (_, birth, birth_hash) = crate::database_birth::personal(node_seed, &identity)?;
        let known = OnceLock::new();
        let _ = known.set((birth_hash, birth.position.lamport));
        Ok(Self {
            database: DatabaseId::from_hex(&database_id)
                .map_err(|_| "database id is not hex".to_owned())?,
            device_hex: identity.device_id.to_hex(),
            sealer: Sealer::for_node_seed(node_seed)?,
            birth: known,
            birth_entry: None,
            signed: None,
            identity,
        })
    }

    /// The author of a shared database this node owns, sealing with its read key,
    /// and registered for the sync code. Its birth is the one of `birth.json`
    /// when this device created the database (randomly or from a retry key); a
    /// device that joined it by id has none until it binds the birth it pulled
    /// (see [`Self::bind_birth`]).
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
        let birth_entry = match crate::database_birth::load(home, database_id)? {
            Some(material) => {
                let (entry, hash) =
                    crate::database_birth::owned(&material, node_seed, database_id, &identity)?;
                let _ = known.set((hash, entry.header().lamport));
                Some(entry)
            }
            None => None,
        };
        let author = Arc::new(Self {
            database,
            device_hex: identity.device_id.to_hex(),
            sealer: Sealer::for_read_key(database, read_key),
            birth: known,
            birth_entry,
            signed: Some(Mutex::new(BTreeMap::new())),
            identity,
        });
        authors()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                (home.to_path_buf(), database_id.to_owned()),
                Arc::clone(&author),
            );
        Ok(author)
    }

    /// The signed birth of a shared database this device minted.
    pub(crate) fn birth_entry(&self) -> Option<&SignedEntry> {
        self.birth_entry.as_ref()
    }

    /// The key that signs every entry.
    pub(crate) fn node_key(&self) -> mutation_log::NodeKey {
        self.identity.node_key
    }

    /// The birth that every entry cites, once it is known.
    pub(crate) fn birth(&self) -> Option<(EntryHash, u64)> {
        self.birth.get().copied()
    }

    /// Set the birth a second device of the owner pulled. A birth already set stays.
    pub(crate) fn bind_birth(&self, hash: EntryHash, order: u64) {
        let _ = self.birth.set((hash, order));
    }

    /// Take the entries signed at sequence `through` or below, in sequence order.
    /// The caller passes the last sequence the store committed, so every entry it
    /// takes is the one in the spool at that sequence.
    pub(crate) fn take_signed(&self, through: u64) -> Vec<(u64, Vec<u8>)> {
        let Some(signed) = &self.signed else {
            return Vec::new();
        };
        let mut held = signed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let later = held.split_off(&through.saturating_add(1));
        let taken = std::mem::replace(&mut *held, later);
        taken.into_iter().collect()
    }
}

impl CaptureAuthor for DatabaseAuthor {
    fn device(&self) -> &str {
        &self.device_hex
    }

    fn seal_file(&self, seq: u64, plain: &[u8]) -> Result<Vec<u8>, String> {
        self.sealer
            .seal(self.identity.node_key, self.identity.device_id, seq, plain)
    }

    fn sign(
        &self,
        previous: Option<&LocalEntry>,
        order: u64,
        body: &[u8],
        file_sha256: Option<&str>,
        note: Option<&[u8]>,
    ) -> Result<SignedLocal, String> {
        // Only the inbox of a shared database passes a note: the proposal an
        // owner write accepts.
        let acceptance = match note {
            None => None,
            Some(_) if self.signed.is_none() => {
                return Err("a captured write of this database takes no note".into());
            }
            Some(bytes) => Some(Acceptance::decode(bytes)?),
        };
        let (birth_hash, birth_order) = self.birth.get().copied().ok_or(NO_BIRTH)?;
        if order >= LAMPORT_LIMIT {
            return Err("the order value of a write is at or past the lamport limit".into());
        }
        let head = match previous {
            Some(held) => Some(StreamHead {
                entry_hash: EntryHash::from_hex(&held.hash)
                    .map_err(|_| "the entry before this one has a bad hash".to_owned())?,
                writer_seq: held.seq,
                lamport: held.order,
            }),
            None => None,
        };
        let file = match file_sha256 {
            Some(sha256) => Some(MutationFileRef {
                file_handle: "file".to_owned(),
                sha256: Hex32::from_hex(sha256)
                    .map_err(|_| "a file digest is not hex".to_owned())?,
            }),
            None => None,
        };
        let mut author = AuthorCtx {
            database_id: self.database,
            node_key: self.identity.node_key,
            device_id: self.identity.device_id,
            stream_head: head,
            seen_heads: vec![birth_hash],
            seen_lamports: vec![birth_order],
            authored_at_ms: order,
        };
        let from = acceptance.map(|accepted| {
            author.cite(accepted.proposal, accepted.lamport);
            accepted.from
        });
        let entry = sign_direct(&author, &self.identity, &self.sealer, body, file, from)?;
        // The store stamped the write with this order value. An entry that could
        // only be signed under a higher one would disagree with its own record.
        if entry.header().lamport != order {
            return Err("the order value of a write is not above the entry before it".into());
        }
        let hash = entry_hash(&entry).map_err(|error| error.to_string())?;
        let bytes = serde_json::to_vec(&entry).map_err(|_| "cannot encode a signed entry")?;
        if let Some(signed) = &self.signed {
            signed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(entry.header().writer_seq, bytes.clone());
        }
        Ok(SignedLocal {
            entry: bytes,
            hash: hash.to_hex(),
        })
    }
}

/// The `log_note` of an owner write that accepts a member proposal. The entry
/// cites the proposal and names it in `incorporated_from`, so the acceptance is
/// signed in the commit that writes the change.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct Acceptance {
    pub(crate) proposal: EntryHash,
    pub(crate) lamport: u64,
    pub(crate) from: mutation_log::IncorporatedFrom,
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
/// A publisher decision may identify the proposal it incorporates.
pub(crate) fn sign_direct(
    ctx: &AuthorCtx,
    identity: &AuthorIdentity,
    sealer: &Sealer,
    plain: &[u8],
    file: Option<MutationFileRef>,
    incorporated_from: Option<mutation_log::IncorporatedFrom>,
) -> Result<mutation_log::SignedEntry, String> {
    let seq = ctx
        .stream_head
        .map_or(Some(1), |head| head.writer_seq.checked_add(1))
        .ok_or("the device stream sequence is exhausted")?;
    let body = DataBody {
        stream: StreamKind::Direct,
        namespace: SEALED_NAMESPACE.to_owned(),
        payload: sealer.seal(ctx.node_key, ctx.device_id, seq, plain)?,
        file,
        incorporated_from,
        grant_at_device: None,
        grant_at_seq: None,
    };
    author_data(ctx, &identity.signing_key, body).map_err(|error| error.to_string())
}

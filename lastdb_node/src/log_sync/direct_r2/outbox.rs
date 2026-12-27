//! Persist the existing signed cloud bundle and its exact encrypted retry bytes before upload.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

use app_identity_crypto::hex_lower;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cloud_log_storage::{
    decode_bundle, open_object, seal_object, BundleCursor, BundleIndex, DecodedBundle, ObjectKey,
};
use mutation_log::{EntryId, SignedEntry};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_JOURNAL_BYTES: u64 = 2 * relay_protocol::MAX_SEGMENT_BYTES + 4096;

/// The exact request ID and ciphertext for retry. Neither exposed nor replaced on a conflict.
#[derive(Serialize, Deserialize)]
pub struct PendingBundle {
    object: String,
    upload_id: String,
    first_bundle: BundleIndex,
    first_mutation: u64,
    previous: String,
    blob_id: String,
    sealed: String,
}

/// A verified journal record and the immutable request body reconstructed from it.
pub struct PreparedBundle {
    pub object: ObjectKey,
    pub upload_id: String,
    pub blob_id: String,
    pub bytes: Vec<u8>,
    pub decoded: DecodedBundle,
}

impl PendingBundle {
    /// Stage one bundle that the existing node would otherwise encode for the relay.
    /// A previous journal wins, even after a process restart. Never re-encrypt a retry.
    ///
    /// # Errors
    /// Refuses a mismatched journal, invalid bundle, or inability to durably stage it.
    pub fn stage(
        path: &Path,
        owner: &str,
        generation: &str,
        read_key: &[u8; 32],
        cursor: BundleCursor,
        entries: &[&SignedEntry],
    ) -> Result<PreparedBundle, String> {
        Self::stage_at(
            path,
            owner,
            generation,
            read_key,
            cursor,
            entries,
            ObjectKey::bundle(
                owner,
                &cursor.database.to_hex(),
                generation,
                &cursor.stream.to_hex(),
                cursor.next_bundle_index,
            )?,
        )
    }

    /// Stage a proposal-stream file under the proposals object prefix.
    pub fn stage_proposal(
        path: &Path,
        owner: &str,
        generation: &str,
        read_key: &[u8; 32],
        cursor: BundleCursor,
        entries: &[&SignedEntry],
    ) -> Result<PreparedBundle, String> {
        Self::stage_at(
            path,
            owner,
            generation,
            read_key,
            cursor,
            entries,
            ObjectKey::proposal(
                owner,
                &cursor.database.to_hex(),
                generation,
                &cursor.stream.to_hex(),
                cursor.next_bundle_index,
            )?,
        )
    }

    fn stage_at(
        path: &Path,
        owner: &str,
        generation: &str,
        read_key: &[u8; 32],
        cursor: BundleCursor,
        entries: &[&SignedEntry],
        key: ObjectKey,
    ) -> Result<PreparedBundle, String> {
        if let Some(pending) = Self::resume(path, owner, generation, read_key, cursor)? {
            return Ok(pending);
        }
        let bundle = relay_protocol::encode_segment(entries)?;
        decode_bundle(&bundle.bytes, cursor)?;
        let bytes = seal_object(&key, read_key, &bundle.bytes, rand::random())
            .map_err(|_| "cannot seal direct R2 bundle")?;
        let pending = Self {
            object: key.as_str().to_owned(),
            upload_id: hex_lower(&rand::random::<[u8; 32]>()),
            first_bundle: cursor.next_bundle_index,
            first_mutation: cursor.next_mutation_seq,
            previous: cursor.previous.to_hex(),
            blob_id: hex_lower(&Sha256::digest(&bytes)),
            sealed: URL_SAFE_NO_PAD.encode(bytes),
        };
        let persisted = persist_new(path, &pending.upload_id, &pending)?;
        if persisted {
            return pending.prepare(key, read_key, cursor);
        }
        Self::load(path)?
            .ok_or_else(|| "direct R2 outbox disappeared from a concurrent writer".to_owned())?
            .prepare(key, read_key, cursor)
    }

    /// Recover a previously staged file without drawing a different prefix from the spool.
    ///
    /// # Errors
    /// Refuses a journal that does not match or securely precede the supplied durable cursor.
    pub fn resume(
        path: &Path,
        owner: &str,
        generation: &str,
        read_key: &[u8; 32],
        cursor: BundleCursor,
    ) -> Result<Option<PreparedBundle>, String> {
        let Some(pending) = Self::load(path)? else {
            return Ok(None);
        };
        let old = BundleCursor {
            next_bundle_index: pending.first_bundle,
            next_mutation_seq: pending.first_mutation,
            previous: EntryId::from_hex(&pending.previous)
                .map_err(|_| "direct R2 outbox has an invalid predecessor")?,
            ..cursor
        };
        let bundle = ObjectKey::bundle(
            owner,
            &cursor.database.to_hex(),
            generation,
            &cursor.stream.to_hex(),
            old.next_bundle_index,
        )?;
        let proposal = ObjectKey::proposal(
            owner,
            &cursor.database.to_hex(),
            generation,
            &cursor.stream.to_hex(),
            old.next_bundle_index,
        )?;
        let key = if pending.object == bundle.as_str() {
            bundle
        } else if pending.object == proposal.as_str() {
            proposal
        } else {
            return Err("direct R2 outbox object path disagrees with its journal".into());
        };
        let held = pending.prepare(key, read_key, old)?;
        if old == cursor {
            return Ok(Some(held));
        }
        held.retire_after_commit(path, cursor)?;
        Ok(None)
    }

    fn load(path: &Path) -> Result<Option<Self>, String> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err("cannot open direct R2 outbox".into()),
        };
        let mut bytes = Vec::new();
        file.take(MAX_JOURNAL_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "cannot read direct R2 outbox")?;
        if bytes.len() as u64 > MAX_JOURNAL_BYTES {
            return Err("direct R2 outbox exceeds its byte limit".into());
        }
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| "invalid direct R2 outbox".into())
    }

    fn prepare(
        self,
        object: ObjectKey,
        read_key: &[u8; 32],
        cursor: BundleCursor,
    ) -> Result<PreparedBundle, String> {
        if self.object != object.as_str()
            || self.first_bundle != cursor.next_bundle_index
            || self.first_mutation != cursor.next_mutation_seq
            || self.previous != cursor.previous.to_hex()
            || !relay_protocol::is_hex64(&self.upload_id)
        {
            return Err("direct R2 outbox does not match the current file; preserved".into());
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(self.sealed)
            .map_err(|_| "invalid direct R2 outbox ciphertext")?;
        if hex_lower(&Sha256::digest(&bytes)) != self.blob_id {
            return Err("direct R2 outbox ciphertext digest failed".into());
        }
        let plaintext = open_object(&object, read_key, &bytes)
            .map_err(|_| "direct R2 outbox cannot be opened for this file")?;
        let decoded = decode_bundle(&plaintext, cursor)?;
        Ok(PreparedBundle {
            object,
            upload_id: self.upload_id,
            blob_id: self.blob_id,
            bytes,
            decoded,
        })
    }
}

impl PreparedBundle {
    /// Retire the exact journal only after remote reconciliation and durable local cursor commit.
    ///
    /// # Errors
    /// Refuses to remove a missing or different journal, or reports an I/O failure.
    pub fn retire_after_commit(
        &self,
        path: &Path,
        durable_next: BundleCursor,
    ) -> Result<(), String> {
        if durable_next != self.decoded.next() {
            return Err("direct R2 cursor does not confirm the staged file".into());
        }
        let held =
            PendingBundle::load(path)?.ok_or("direct R2 outbox is absent during confirmation")?;
        if held.upload_id != self.upload_id
            || held.blob_id != self.blob_id
            || held.object != self.object.as_str()
        {
            return Err("direct R2 outbox changed; preserved".into());
        }
        fs::remove_file(path).map_err(|_| "cannot retire confirmed direct R2 outbox")?;
        sync_parent(path).map_err(|_| "cannot sync direct R2 outbox directory".to_owned())
    }
}

pub(super) fn sync_parent(path: &Path) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("the outbox must have a parent directory"))?;
    File::open(parent)?.sync_all()
}

pub(in crate::log_sync) fn persist_new(
    path: &Path,
    upload_id: &str,
    value: &impl Serialize,
) -> Result<bool, String> {
    let serialized = serde_json::to_vec(value).map_err(|_| "cannot encode direct R2 outbox")?;
    if serialized.len() as u64 > MAX_JOURNAL_BYTES {
        return Err("direct R2 outbox exceeds its byte limit".into());
    }
    let temp = path.with_extension(format!("staging-{upload_id}"));
    let mut options = OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&temp)
        .map_err(|_| "cannot create direct R2 outbox staging file")?;
    let linked = (|| -> io::Result<()> {
        file.write_all(&serialized)?;
        file.sync_all()?;
        fs::hard_link(&temp, path)
    })();
    drop(file);
    let _ = fs::remove_file(&temp);
    match linked {
        Ok(()) => {
            sync_parent(path).map_err(|_| "cannot sync direct R2 outbox directory")?;
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(_) => Err("cannot persist direct R2 outbox".into()),
    }
}

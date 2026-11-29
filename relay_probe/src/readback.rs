//! Read-back: a node with a `read` grant lists the publisher's streams, reads each from its first
//! entry, checks what the relay returned, and downloads every blob an entry names.
//!
//! The relay is untrusted transport, so the reader checks the bytes itself with the product's
//! wire code: every signature verifies, every stream is one unbroken chain from sequence 1
//! (`prev_hash` is the hash of the entry before), and the head `log.streams` lists is the hash of
//! the last entry. Each blob must have the length and the SHA-256 its entry names. This is the
//! transport half of a restore; which entries count is the node's rule and real nodes prove it.

use std::collections::BTreeMap;

use futures::stream::{self, TryStreamExt};
use mutation_log::{entry_hash, verify_entry_signature, EntryHash, Hex32, SignedEntry};
use sha2::{Digest, Sha256};

use crate::relay::{RelayClient, READ_LIMIT};
use crate::upload::UploadReport;

/// What the reader got from the relay.
pub struct ReadBack {
    /// The publisher's streams, each from its first entry, by device id (hex).
    pub streams: BTreeMap<String, Vec<SignedEntry>>,
}

impl ReadBack {
    /// The first entry of the stream of `device_hex`.
    pub fn first(&self, device_hex: &str) -> Result<&SignedEntry, String> {
        self.streams
            .get(device_hex)
            .and_then(|entries| entries.first())
            .ok_or_else(|| format!("the reader got no entry of stream {device_hex}"))
    }
}

pub async fn read_back(
    client: &RelayClient,
    up: &UploadReport,
    concurrency: usize,
) -> Result<ReadBack, String> {
    let owner = up.owner.to_hex();
    let mut streams = BTreeMap::new();
    let mut named = Vec::new();
    for listed in client.streams(&owner).await? {
        let entries = client.read(&owner, &listed.device_id, 1).await?;
        if entries.len() >= READ_LIMIT as usize {
            return Err(format!(
                "stream {} has a full page; the probe writes fewer entries",
                listed.device_id
            ));
        }
        let head = check_chain(&listed.device_id, &entries)?;
        if (entries.len() as u64, head.to_hex()) != (listed.head_seq, listed.head_hash.clone()) {
            return Err(format!(
                "log.streams lists head {} {} for stream {}, log.read ends at {} {}",
                listed.head_seq,
                listed.head_hash,
                listed.device_id,
                entries.len(),
                head.to_hex()
            ));
        }
        named.extend(entries.iter().filter_map(file_of));
        streams.insert(listed.device_id, entries);
    }
    let mut want: Vec<Hex32> = up.blobs.iter().map(|(sha256, _)| *sha256).collect();
    want.sort();
    named.sort();
    if named != want {
        return Err(format!(
            "the entries read back name {} blobs, the upload wrote {}",
            named.len(),
            want.len()
        ));
    }
    stream::iter(up.blobs.iter().map(Ok::<_, String>))
        .try_for_each_concurrent(concurrency, |(sha256, size)| async move {
            let hex = sha256.to_hex();
            let bytes = client.blob_get(&hex, *size).await?;
            let digest: [u8; 32] = Sha256::digest(&bytes).into();
            if bytes.len() as u64 != *size || Hex32::from_bytes(digest) != *sha256 {
                return Err(format!("blob {hex} came back with other bytes"));
            }
            Ok(())
        })
        .await?;
    Ok(ReadBack { streams })
}

/// Every signature verifies and the entries are sequence 1, 2, ... of `device_hex`, each naming
/// the hash of the one before. Returns the hash of the last entry.
fn check_chain(device_hex: &str, entries: &[SignedEntry]) -> Result<EntryHash, String> {
    let mut prev = EntryHash::ZERO;
    for (index, entry) in entries.iter().enumerate() {
        let header = entry.header();
        verify_entry_signature(entry)
            .map_err(|e| format!("stream {device_hex} entry {}: {e}", index + 1))?;
        if header.device_id.to_hex() != device_hex
            || header.writer_seq != index as u64 + 1
            || header.prev_hash != prev
        {
            return Err(format!(
                "stream {device_hex} is not one chain at entry {}",
                index + 1
            ));
        }
        prev = entry_hash(entry).map_err(|e| e.to_string())?;
    }
    if entries.is_empty() {
        return Err(format!("stream {device_hex} came back empty"));
    }
    Ok(prev)
}

/// The blob a data entry names as its file.
fn file_of(entry: &SignedEntry) -> Option<Hex32> {
    match entry {
        SignedEntry::Data { body, .. } => body.file.as_ref().map(|file| file.sha256),
        _ => None,
    }
}

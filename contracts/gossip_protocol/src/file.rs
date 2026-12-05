//! Immutable log-file identity and bounded framing; canonical entry verification stays shared.

use crate::{ContractError, Hex32, Lane, SignedEntry, StreamRef, MAX_LOG_BYTES, U64};
use mutation_log::{entry_hash, verify_entry_signature, StreamKind};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Write as _;

/// The exact original chain range and bytes of one transport file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileIdentity {
    /// Original author/device chain and its permanent stored-log lane.
    pub stream: StreamRef,
    /// First original sequence, at least one.
    pub first_seq: U64,
    /// Last original sequence, inclusive.
    pub last_seq: U64,
    /// Canonical hash immediately before the file.
    pub prev_hash: Hex32,
    /// Canonical hash of the last entry.
    pub last_hash: Hex32,
    /// SHA-256 of the exact NDJSON file bytes.
    pub sha256: Hex32,
    /// Exact uploaded byte length, including each line's newline.
    pub bytes: U64,
}

impl FileIdentity {
    /// Check framing. Signatures and actual bytes must also be checked with [`decode_file`].
    pub fn check(&self) -> Result<(), ContractError> {
        self.stream.check()?;
        if self.first_seq.get() == 0 || self.last_seq < self.first_seq {
            return Err(ContractError::Invalid("file.range"));
        }
        if self.bytes.get() == 0 || self.bytes.get() > MAX_LOG_BYTES {
            return Err(ContractError::Invalid("file.bytes"));
        }
        if (self.first_seq.get() == 1) != (self.prev_hash == Hex32::ZERO)
            || self.last_hash == Hex32::ZERO
            || self.sha256 == Hex32::ZERO
        {
            return Err(ContractError::Invalid("file.hashes"));
        }
        Ok(())
    }

    /// Stable file id: SHA-256 of `lastdb-r2-file-v1`, NUL, then canonical identity JSON.
    pub fn id(&self) -> Result<Hex32, ContractError> {
        self.check()?;
        let value = serde_json::to_value(self).map_err(|_| ContractError::Encoding)?;
        let json =
            app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
        let mut hash = Sha256::new();
        hash.update(b"lastdb-r2-file-v1\0");
        hash.update(json);
        Ok(Hex32::from_bytes(hash.finalize().into()))
    }
}

/// Closed transport bytes and their immutable identity. Persist both before requesting storage.
#[derive(Clone, Debug)]
pub struct EncodedFile {
    /// Exact bytes retried unchanged after interruption or an uncertain response.
    pub bytes: Vec<u8>,
    /// Description derived from those bytes and their original signed entries.
    pub identity: FileIdentity,
}

/// Select the stored log without changing the original entry's signed format.
#[must_use]
pub const fn entry_lane(entry: &SignedEntry) -> Lane {
    if let SignedEntry::Data { body, .. } = entry {
        if matches!(body.stream, StreamKind::Proposal) {
            return Lane::Pending;
        }
    }
    Lane::Published
}

/// Encode entries from one contiguous lane-bound chain, verifying original signatures and links.
/// This does not establish grants, publication, dependencies or record validity.
pub fn encode_file(entries: &[SignedEntry], lane: Lane) -> Result<EncodedFile, ContractError> {
    let mut writer = FileWriter {
        bytes: Vec::new(),
        exceeded: false,
    };
    for entry in entries {
        if serde_json::to_writer(&mut writer, entry).is_err() || writer.write_all(b"\n").is_err() {
            return Err(if writer.exceeded {
                ContractError::Invalid("file.bytes")
            } else {
                ContractError::Encoding
            });
        }
    }
    let bytes = writer.bytes;
    let identity = describe(entries, lane, &bytes)?;
    Ok(EncodedFile { bytes, identity })
}

/// Verify exact bytes, every original signature, database/stream, sequence and hash adjacency.
/// Replay still requires canonical admission, `AcceptEntry`, dependencies and transaction rules.
pub fn decode_file(
    identity: &FileIdentity,
    bytes: &[u8],
) -> Result<Vec<SignedEntry>, ContractError> {
    identity.check()?;
    if bytes.len() as u64 != identity.bytes.get()
        || Hex32::from_bytes(Sha256::digest(bytes).into()) != identity.sha256
    {
        return Err(ContractError::Invalid("file.sha256"));
    }
    let lines = bytes
        .strip_suffix(b"\n")
        .ok_or(ContractError::Invalid("file.newline"))?;
    let entries = lines
        .split(|byte| *byte == b'\n')
        .map(|line| serde_json::from_slice(line).map_err(|_| ContractError::Invalid("file.entry")))
        .collect::<Result<Vec<SignedEntry>, _>>()?;
    if &describe(&entries, identity.stream.lane, bytes)? != identity {
        return Err(ContractError::Invalid("file.identity"));
    }
    Ok(entries)
}

fn describe(
    entries: &[SignedEntry],
    lane: Lane,
    bytes: &[u8],
) -> Result<FileIdentity, ContractError> {
    let first = entries
        .first()
        .ok_or(ContractError::Invalid("file.empty"))?;
    let head = first.header();
    let stream = StreamRef {
        database_id: head.database_id,
        node_key: head.node_key,
        device_id: head.device_id,
        lane,
    };
    let mut previous = head.prev_hash;
    let mut last_seq = head.writer_seq;
    for (offset, entry) in entries.iter().enumerate() {
        let current = entry.header();
        let expected = head.writer_seq.checked_add(offset as u64);
        if current.database_id != stream.database_id
            || current.node_key != stream.node_key
            || current.device_id != stream.device_id
            || Some(current.writer_seq) != expected
            || current.prev_hash != previous
            || entry_lane(entry) != lane
        {
            return Err(ContractError::Invalid("file.chain"));
        }
        verify_entry_signature(entry).map_err(|_| ContractError::Signature)?;
        previous = entry_hash(entry).map_err(|_| ContractError::Encoding)?;
        last_seq = current.writer_seq;
    }
    let identity = FileIdentity {
        stream,
        first_seq: head.writer_seq.into(),
        last_seq: last_seq.into(),
        prev_hash: head.prev_hash,
        last_hash: previous,
        sha256: Hex32::from_bytes(Sha256::digest(bytes).into()),
        bytes: (bytes.len() as u64).into(),
    };
    identity.check()?;
    Ok(identity)
}

/// Memory-only writer that refuses each serializer chunk before growing past the file cap.
struct FileWriter {
    bytes: Vec<u8>,
    exceeded: bool,
}

impl std::io::Write for FileWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.bytes.len().saturating_add(bytes.len()) as u64 > MAX_LOG_BYTES {
            self.exceeded = true;
            return Err(std::io::Error::other("log file exceeds byte cap"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

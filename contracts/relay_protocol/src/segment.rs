//! Pure NDJSON framing and validation for log segments.

use app_identity_crypto::hex_lower;
use mutation_log::{entry_hash, SignedEntry};
use sha2::{Digest, Sha256};

use crate::{error_fields, is_hex64, Refusal, SegmentAppend, SegmentRef, MAX_SEGMENT_BYTES};

/// A serialized NDJSON segment blob together with its [`SegmentAppend`] descriptor.
#[derive(Clone, Debug)]
pub struct EncodedSegment {
    /// Raw NDJSON bytes (each signed entry serialized as JSON followed by `\n`).
    pub bytes: Vec<u8>,
    /// Wire descriptor for `log.append` (`segment`).
    pub append: SegmentAppend,
}

/// Encode a contiguous non-empty slice of signed entries from one stream into an NDJSON segment.
///
/// # Errors
///
/// Returns an error if `entries` is empty, spans multiple writers/devices, is not contiguous in
/// `writer_seq`, exceeds [`MAX_SEGMENT_BYTES`], or fails JSON/hash encoding.
pub fn encode_segment(entries: &[&SignedEntry]) -> Result<EncodedSegment, String> {
    let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
        return Err("cannot encode an empty log segment".into());
    };
    let first_header = first.header();
    let mut bytes = Vec::new();
    for (offset, entry) in entries.iter().enumerate() {
        let header = entry.header();
        let expected_seq = first_header
            .writer_seq
            .checked_add(offset as u64)
            .ok_or_else(|| "log segment sequence overflow".to_owned())?;
        if header.node_key != first_header.node_key
            || header.device_id != first_header.device_id
            || header.writer_seq != expected_seq
        {
            return Err("log segment entries are not contiguous on one stream".into());
        }
        serde_json::to_writer(&mut bytes, entry)
            .map_err(|_| "cannot encode signed entry".to_owned())?;
        bytes.push(b'\n');
    }
    let byte_len = bytes.len() as u64;
    if byte_len > MAX_SEGMENT_BYTES {
        return Err("log segment exceeds maximum byte length".into());
    }
    let sha256 = hex_lower(&Sha256::digest(&bytes));
    let last_header = last.header();
    let append = SegmentAppend {
        device_id: last_header.device_id.to_hex(),
        first_seq: first_header.writer_seq,
        last_seq: last_header.writer_seq,
        last_hash: entry_hash(last).map_err(|e| e.to_string())?.to_hex(),
        sha256,
        bytes: byte_len,
    };
    Ok(EncodedSegment { bytes, append })
}

/// Decode and validate the NDJSON bytes of a fetched log segment against its [`SegmentRef`].
///
/// Verifies byte bounds, trailing newline, stream identity (`node_key`, `device_id`), contiguous
/// sequence numbers `first_seq..=last_seq`, and `entry_hash(last) == last_hash`. Entry signatures
/// and chain hashes remain the caller's responsibility.
///
/// # Errors
///
/// Returns a descriptive error naming `segment.sha256` if any framing or metadata check fails.
pub fn decode_segment(segment: &SegmentRef, bytes: &[u8]) -> Result<Vec<SignedEntry>, String> {
    decode_segment_with(segment, bytes, |line| serde_json::from_slice(line).ok())
}

/// [`decode_segment`] with the reader of one line: an entry, or `None` for a line that is not
/// one.
pub(crate) fn decode_segment_with(
    segment: &SegmentRef,
    bytes: &[u8],
    read: fn(&[u8]) -> Option<SignedEntry>,
) -> Result<Vec<SignedEntry>, String> {
    let bad = |what: &str| format!("log segment {}: {what}", segment.sha256);
    if segment.bytes == 0 || segment.bytes > MAX_SEGMENT_BYTES {
        return Err(bad("has an unusable length"));
    }
    if bytes.len() as u64 != segment.bytes {
        return Err(bad("has another length than the relay named"));
    }
    if segment.last_seq < segment.first_seq {
        return Err(bad("not a list of entries"));
    }
    if bytes.last() != Some(&b'\n') {
        return Err(bad("not a list of entries"));
    }
    let mut entries = Vec::new();
    for (offset, line) in bytes[..bytes.len() - 1]
        .split(|byte| *byte == b'\n')
        .enumerate()
    {
        let entry = read(line).ok_or_else(|| bad("holds an invalid entry"))?;
        let header = entry.header();
        if header.node_key.to_hex() != segment.node_key
            || header.device_id.to_hex() != segment.device_id
            || Some(header.writer_seq) != segment.first_seq.checked_add(offset as u64)
        {
            return Err(bad("holds another entry than the relay named"));
        }
        entries.push(entry);
    }
    let last = entries.last().ok_or_else(|| bad("is empty"))?;
    if last.header().writer_seq != segment.last_seq
        || !entry_hash(last).is_ok_and(|hash| hash.to_hex() == segment.last_hash)
    {
        return Err(bad("does not end at the entry the relay named"));
    }
    Ok(entries)
}

/// The `kind` of the first entry in the bytes of a log segment that this build does not know,
/// reduced for display. A reader whose [`decode_segment`] failed asks this, and on `Some`
/// reports `mutation_log::EntryReadError::NewerLastDb` instead of a damaged segment. `None`
/// when every line that is JSON is an entry of a known kind.
#[must_use]
pub fn newer_kind_in_segment(bytes: &[u8]) -> Option<String> {
    bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .find_map(|line| {
            let entry: serde_json::Value = serde_json::from_slice(line).ok()?;
            mutation_log::unknown_kind(&entry)
        })
}

impl SegmentAppend {
    /// Validate the fields of a `log.append` segment request.
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` naming the failing `segment.*` field.
    pub fn check(&self, max_blob_bytes: Option<u64>) -> Result<(), Refusal> {
        if !is_hex64(&self.device_id) {
            return Err(Refusal::invalid(error_fields::SEGMENT_DEVICE_ID));
        }
        if self.first_seq == 0 {
            return Err(Refusal::invalid(error_fields::SEGMENT_FIRST_SEQ));
        }
        if self.last_seq < self.first_seq {
            return Err(Refusal::invalid(error_fields::SEGMENT_LAST_SEQ));
        }
        if !is_hex64(&self.last_hash) {
            return Err(Refusal::invalid(error_fields::SEGMENT_LAST_HASH));
        }
        if !is_hex64(&self.sha256) {
            return Err(Refusal::invalid(error_fields::SEGMENT_SHA256));
        }
        if self.bytes == 0 || max_blob_bytes.is_some_and(|limit| self.bytes > limit) {
            return Err(Refusal::invalid(error_fields::SEGMENT_BYTES));
        }
        Ok(())
    }
}

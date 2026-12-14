//! Pure framing and validation for log segments.
//!
//! A log segment is a blob of frames in stream order, each after its length:
//! `count × (length(4, big-endian) ‖ frame)`. The frames are the exact bytes their writer
//! signed.

use app_identity_crypto::hex_lower;
use mutation_log::{EntryReadError, SignedEntry};
use sha2::{Digest, Sha256};

use crate::{error_fields, is_hex64, Refusal, SegmentAppend, SegmentRef, MAX_SEGMENT_BYTES};

/// A serialized segment blob together with its [`SegmentAppend`] descriptor.
#[derive(Clone, Debug)]
pub struct EncodedSegment {
    /// The blob: each frame after its 4-byte big-endian length.
    pub bytes: Vec<u8>,
    /// Wire descriptor for `log.append` (`segment`).
    pub append: SegmentAppend,
}

/// Encode a contiguous non-empty slice of signed entries from one stream into a segment.
///
/// # Errors
///
/// Returns an error if `entries` is empty, spans multiple writers/devices, is not contiguous in
/// `writer_seq`, or exceeds [`MAX_SEGMENT_BYTES`].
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
        let frame = entry.frame();
        let length =
            u32::try_from(frame.len()).map_err(|_| "a signed entry is too long".to_owned())?;
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(frame);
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
        last_hash: last.id().to_hex(),
        sha256,
        bytes: byte_len,
    };
    Ok(EncodedSegment { bytes, append })
}

/// The frames of a segment blob, in order. `None` when the blob is not a list of frames each
/// after its length.
#[must_use]
pub fn segment_frames(bytes: &[u8]) -> Option<Vec<&[u8]>> {
    let mut frames = Vec::new();
    let mut rest = bytes;
    while !rest.is_empty() {
        let (length, after) = rest.split_first_chunk::<4>()?;
        let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
        if length == 0 || after.len() < length {
            return None;
        }
        let (frame, after) = after.split_at(length);
        frames.push(frame);
        rest = after;
    }
    Some(frames)
}

/// Decode and validate the bytes of a fetched log segment against its [`SegmentRef`].
///
/// Verifies byte bounds, the framing, the signature of every frame over its bytes, stream
/// identity (`node_key`, `device_id`), contiguous sequence numbers `first_seq..=last_seq`, and
/// that the id of the last entry is `last_hash`. The chain links remain the caller's
/// responsibility.
///
/// # Errors
///
/// Returns a descriptive error naming `segment.sha256` if any framing or metadata check fails.
pub fn decode_segment(segment: &SegmentRef, bytes: &[u8]) -> Result<Vec<SignedEntry>, String> {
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
    let frames = segment_frames(bytes).ok_or_else(|| bad("not a list of entries"))?;
    let mut entries = Vec::with_capacity(frames.len());
    for (offset, frame) in frames.into_iter().enumerate() {
        let entry = SignedEntry::from_frame(frame).map_err(|_| bad("holds an invalid entry"))?;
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
    if last.header().writer_seq != segment.last_seq || last.id().to_hex() != segment.last_hash {
        return Err(bad("does not end at the entry the relay named"));
    }
    Ok(entries)
}

/// The label of the first frame in the bytes of a log segment that verifies and that this
/// build does not know. A reader whose [`decode_segment`] failed asks this, and on `Some`
/// reports `mutation_log::EntryReadError::NewerLastDb` instead of a damaged segment. `None`
/// when the blob is not a list of frames or every frame is of a known label.
#[must_use]
pub fn newer_kind_in_segment(bytes: &[u8]) -> Option<String> {
    mutation_log::newer_label(segment_frames(bytes)?)
}

/// The label of the first entry in the body of a 200 `log.read` answer that verifies and that
/// this build does not know. A reader whose parse of the answer failed asks this, and on
/// `Some` reports `mutation_log::EntryReadError::NewerLastDb` instead of a damaged answer: the
/// database needs a newer LastDB. `None` when the body is not JSON or every entry is of a
/// known label.
#[must_use]
pub fn newer_kind_in_read(body: &str) -> Option<String> {
    let answer: serde_json::Value = serde_json::from_str(body).ok()?;
    answer
        .get("entries")?
        .as_array()?
        .iter()
        .filter_map(serde_json::Value::as_str)
        .find_map(|text| match SignedEntry::from_text(text) {
            Err(EntryReadError::NewerLastDb { kind }) => Some(kind),
            _ => None,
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

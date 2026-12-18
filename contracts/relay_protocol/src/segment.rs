//! Pure framing and validation for log segments.
//!
//! A log segment is a blob of frames in stream order, each after its length, behind an 8-byte
//! magic: `"LDBSEG01" ‖ count × (length(4, big-endian) ‖ frame)`. The frames are the exact bytes
//! their writer signed. Each frame is at most [`MAX_SEGMENT_FRAME_BYTES`].

mod data;

pub use data::*;

use app_identity_crypto::hex_lower;
use mutation_log::{EntryReadError, FrameError, SignedEntry};
use sha2::{Digest, Sha256};

use crate::{
    error_fields, is_hex64, Refusal, SegmentAppend, SegmentRef, MAX_SEGMENT_BYTES,
    MAX_SEGMENT_FRAME_BYTES,
};

/// The first 8 bytes of every log segment blob.
pub const SEGMENT_MAGIC: [u8; 8] = *b"LDBSEG01";

/// A serialized segment blob together with its [`SegmentAppend`] descriptor.
#[derive(Clone, Debug)]
pub struct EncodedSegment {
    /// The blob: [`SEGMENT_MAGIC`], then each frame after its 4-byte big-endian length.
    pub bytes: Vec<u8>,
    /// Wire descriptor for `log.append` (`segment`).
    pub append: SegmentAppend,
}

/// Encode a contiguous non-empty slice of signed entries from one stream into a segment.
///
/// # Errors
///
/// Returns an error if `entries` is empty, spans more than one stream, is not contiguous in
/// `seq`, or exceeds [`MAX_SEGMENT_BYTES`].
pub fn encode_segment(entries: &[&SignedEntry]) -> Result<EncodedSegment, String> {
    let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
        return Err("cannot encode an empty log segment".into());
    };
    let first_header = first.header();
    let mut bytes = SEGMENT_MAGIC.to_vec();
    for (offset, entry) in entries.iter().enumerate() {
        let header = entry.header();
        let expected_seq = first_header
            .seq
            .checked_add(offset as u64)
            .ok_or_else(|| "log segment sequence overflow".to_owned())?;
        if header.signer != first_header.signer
            || header.stream != first_header.stream
            || header.seq != expected_seq
        {
            return Err("log segment entries are not contiguous on one stream".into());
        }
        let frame = entry.frame();
        if frame.len() > MAX_SEGMENT_FRAME_BYTES {
            return Err("a signed entry is too long for a log segment".into());
        }
        let length =
            u32::try_from(frame.len()).map_err(|_| "a signed entry is too long".to_owned())?;
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(frame);
    }
    let byte_len = bytes.len() as u64;
    if byte_len > MAX_SEGMENT_BYTES {
        return Err("log segment exceeds maximum byte length".into());
    }
    let blob_id = hex_lower(&Sha256::digest(&bytes));
    let last_header = last.header();
    let append = SegmentAppend {
        stream: last_header.stream.to_hex(),
        first_seq: first_header.seq,
        last_seq: last_header.seq,
        last_entry_id: last.id().to_hex(),
        blob_id,
        bytes: byte_len,
    };
    Ok(EncodedSegment { bytes, append })
}

/// The frames of a segment blob, in order. `None` when the blob does not start with
/// [`SEGMENT_MAGIC`] or is not a list of frames each after its length, or a frame is longer than
/// [`MAX_SEGMENT_FRAME_BYTES`].
#[must_use]
pub fn segment_frames(bytes: &[u8]) -> Option<Vec<&[u8]>> {
    let mut frames = Vec::new();
    let mut rest = bytes.strip_prefix(&SEGMENT_MAGIC[..])?;
    while !rest.is_empty() {
        let (length, after) = rest.split_first_chunk::<4>()?;
        let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
        if length == 0 || length > MAX_SEGMENT_FRAME_BYTES || after.len() < length {
            return None;
        }
        let (frame, after) = after.split_at(length);
        frames.push(frame);
        rest = after;
    }
    Some(frames)
}

/// The entries of a fetched log segment ([`decode_segment`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentEntries {
    /// The entries, from `first_seq`, in order.
    pub entries: Vec<SignedEntry>,
    /// The format byte of the first frame this build does not understand, when the segment
    /// holds one: `entries` stop before it, and the stream waits there until a build that knows
    /// the format reads it.
    pub stopped_at_format: Option<u8>,
}

/// Decode and validate the bytes of a fetched log segment against its [`SegmentRef`].
///
/// Verifies byte bounds, the framing, the signature of every frame over its bytes, stream
/// identity (`signer`, `stream`), contiguous sequence numbers `first_seq..=last_seq`, and
/// that the id of the last entry is `last_entry_id`. The chain links remain the caller's
/// responsibility. A frame of a format this build does not know ends the entries there
/// ([`SegmentEntries::stopped_at_format`]); the last-entry check is then not made.
///
/// # Errors
///
/// Returns a descriptive error naming `segment.blob_id` if any framing or metadata check fails.
pub fn decode_segment(segment: &SegmentRef, bytes: &[u8]) -> Result<SegmentEntries, String> {
    let bad = |what: &str| format!("log segment {}: {what}", segment.blob_id);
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
        let entry = match SignedEntry::from_frame(frame) {
            Ok(entry) => entry,
            Err(EntryReadError::Invalid(FrameError::UnknownFormat(format))) => {
                return Ok(SegmentEntries {
                    entries,
                    stopped_at_format: Some(format),
                });
            }
            Err(_) => return Err(bad("holds an invalid entry")),
        };
        let header = entry.header();
        if header.signer.to_hex() != segment.signer
            || header.stream.to_hex() != segment.stream
            || Some(header.seq) != segment.first_seq.checked_add(offset as u64)
        {
            return Err(bad("holds another entry than the relay named"));
        }
        entries.push(entry);
    }
    let last = entries.last().ok_or_else(|| bad("is empty"))?;
    if last.header().seq != segment.last_seq || last.id().to_hex() != segment.last_entry_id {
        return Err(bad("does not end at the entry the relay named"));
    }
    Ok(SegmentEntries {
        entries,
        stopped_at_format: None,
    })
}

impl SegmentAppend {
    /// Validate the fields of a `log.append` segment request.
    ///
    /// # Errors
    ///
    /// Returns 400 `invalid_request` naming the failing `segment.*` field.
    pub fn check(&self, max_blob_bytes: Option<u64>) -> Result<(), Refusal> {
        if !is_hex64(&self.stream) {
            return Err(Refusal::invalid(error_fields::SEGMENT_STREAM));
        }
        if self.first_seq == 0 {
            return Err(Refusal::invalid(error_fields::SEGMENT_FIRST_SEQ));
        }
        if self.last_seq < self.first_seq {
            return Err(Refusal::invalid(error_fields::SEGMENT_LAST_SEQ));
        }
        if !is_hex64(&self.last_entry_id) {
            return Err(Refusal::invalid(error_fields::SEGMENT_LAST_ENTRY_ID));
        }
        if !is_hex64(&self.blob_id) {
            return Err(Refusal::invalid(error_fields::SEGMENT_SHA256));
        }
        if self.bytes == 0 || max_blob_bytes.is_some_and(|limit| self.bytes > limit) {
            return Err(Refusal::invalid(error_fields::SEGMENT_BYTES));
        }
        Ok(())
    }
}

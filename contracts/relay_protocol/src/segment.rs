//! Pure framing and validation for log segments.
//!
//! A log segment is a blob of frames in stream order, each after its length, behind an 8-byte
//! magic: `"LDBSEG01" ‖ count × (length(4, big-endian) ‖ frame)`. The frames are the exact bytes
//! their writer signed. Each frame is at most [`MAX_SEGMENT_FRAME_BYTES`].

mod data;

pub use data::*;

use app_identity_crypto::hex_lower;
use mutation_log::SignedEntry;
use sha2::{Digest, Sha256};

use crate::{SegmentAppend, MAX_SEGMENT_BYTES, MAX_SEGMENT_FRAME_BYTES};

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

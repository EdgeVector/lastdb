//! Read the existing signed segment framing without an out-of-band relay descriptor.

use mutation_log::{DatabaseId, EntryId, NodeKey, SignedEntry, StreamId};

use crate::{segment_frames, MAX_SEGMENT_BYTES};

/// Expected next bundle and predecessor, established from the trusted roster and local cursor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BundleCursor {
    pub database: DatabaseId,
    pub signer: NodeKey,
    pub stream: StreamId,
    pub next_seq: u64,
    pub previous: EntryId,
}

/// Verified entries and their next cursor. Advance the durable cursor only after application.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedBundle {
    pub entries: Vec<SignedEntry>,
    pub next: BundleCursor,
}

/// Read an opened R2 bundle as the existing length-prefixed signed frames. A later writer
/// never has to publish an index entry or give the reader a segment descriptor.
///
/// # Errors
/// Refuses an invalid frame, an unsupported entry, or a mismatch with the expected chain.
pub fn decode_bundle(opened: &[u8], expected: BundleCursor) -> Result<DecodedBundle, String> {
    if opened.len() as u64 > MAX_SEGMENT_BYTES || expected.next_seq == 0 {
        return Err("direct R2 bundle exceeds bounds or has a zero sequence".into());
    }
    let frames = segment_frames(opened).ok_or("invalid direct R2 bundle framing")?;
    if frames.is_empty() {
        return Err("empty direct R2 bundle".into());
    }
    let mut entries = Vec::with_capacity(frames.len());
    let mut next = expected;
    for frame in frames {
        let entry = SignedEntry::from_frame(frame).map_err(|error| error.to_string())?;
        if let Some(level) = entry.needs_newer() {
            return Err(format!(
                "direct R2 bundle requires LastDB feature level {level:?}"
            ));
        }
        if !entry.understood() {
            return Err("direct R2 bundle contains an unsupported entry".into());
        }
        let header = entry.header();
        if header.database_id != next.database
            || header.signer != next.signer
            || header.stream != next.stream
            || header.seq != next.next_seq
            || header.prev != next.previous
        {
            return Err("direct R2 bundle does not extend the expected stream chain".into());
        }
        next.previous = entry.id();
        next.next_seq = next
            .next_seq
            .checked_add(1)
            .ok_or("direct R2 bundle sequence overflow")?;
        entries.push(entry);
    }
    Ok(DecodedBundle { entries, next })
}

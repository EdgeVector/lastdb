//! Read the existing signed segment framing without an out-of-band relay descriptor.

use std::num::NonZeroU64;

use mutation_log::{DatabaseId, EntryId, NodeKey, SignedEntry, StreamId};
use serde::{Deserialize, Serialize};

use relay_protocol::{segment_frames, MAX_SEGMENT_BYTES};

/// First physical file in each stream generation, independent of its first mutation sequence.
pub const FIRST_BUNDLE_INDEX: BundleIndex = BundleIndex(NonZeroU64::MIN);

/// A positive file number, deliberately distinct from a signed mutation sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BundleIndex(NonZeroU64);

impl BundleIndex {
    /// Construct a file index from a positive number.
    #[must_use]
    pub fn new(index: u64) -> Option<Self> {
        NonZeroU64::new(index).map(Self)
    }

    /// Physical file number encoded in the object key and checkpoint.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Next file, regardless of how many mutations were in the current file.
    #[must_use]
    pub fn checked_next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

/// Expected next bundle and predecessor, established from the trusted roster and local cursor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BundleCursor {
    pub database: DatabaseId,
    pub signer: NodeKey,
    pub stream: StreamId,
    pub next_bundle_index: BundleIndex,
    pub next_mutation_seq: u64,
    pub previous: EntryId,
}

/// Verified entries and their next cursor. Advance the durable cursor only after application.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedBundle {
    pub entries: Vec<SignedEntry>,
    next: BundleCursor,
}

impl DecodedBundle {
    /// Next file index and the mutation sequence and predecessor it must start with.
    #[must_use]
    pub const fn next(&self) -> BundleCursor {
        self.next
    }
}

/// Read an opened R2 bundle as the existing length-prefixed signed frames. A later writer
/// never has to publish an index entry or give the reader a segment descriptor.
///
/// # Errors
/// Refuses an invalid frame, an unsupported entry, or a mismatch with the expected chain.
pub fn decode_bundle(opened: &[u8], expected: BundleCursor) -> Result<DecodedBundle, String> {
    decode(opened, expected, false)
}

/// As [`decode_bundle`], for a file that may start before the expected entry. A writer whose log
/// moved to another prefix sends again what was not confirmed before, and a reader may hold it.
/// The held entries are left out, so there may be none.
///
/// # Errors
/// As [`decode_bundle`], and refuses a file whose held entries end another chain.
pub fn decode_overlapping_bundle(
    opened: &[u8],
    expected: BundleCursor,
) -> Result<DecodedBundle, String> {
    decode(opened, expected, true)
}

fn decode(opened: &[u8], expected: BundleCursor, overlap: bool) -> Result<DecodedBundle, String> {
    if opened.len() as u64 > MAX_SEGMENT_BYTES || expected.next_mutation_seq == 0 {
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
        let same_stream = header.database_id == next.database
            && header.signer == next.signer
            && header.stream == next.stream;
        if overlap && same_stream && entries.is_empty() && header.seq < next.next_mutation_seq {
            if header.seq.checked_add(1) == Some(next.next_mutation_seq)
                && entry.id() != next.previous
            {
                return Err("direct R2 bundle conflicts with the held stream chain".into());
            }
            continue;
        }
        if !same_stream || header.seq != next.next_mutation_seq || header.prev != next.previous {
            return Err("direct R2 bundle does not extend the expected stream chain".into());
        }
        next.previous = entry.id();
        next.next_mutation_seq = next
            .next_mutation_seq
            .checked_add(1)
            .ok_or("direct R2 bundle sequence overflow")?;
        entries.push(entry);
    }
    next.next_bundle_index = next
        .next_bundle_index
        .checked_next()
        .ok_or("direct R2 bundle index overflow")?;
    Ok(DecodedBundle { entries, next })
}

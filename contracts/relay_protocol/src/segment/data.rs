//! Checks shared by segment senders and relays before storing data.

use std::collections::BTreeSet;

use mutation_log::{EntryId, Hex32, SignedEntry, StreamKind};

use crate::{error_fields, segment_frames, MAX_SEGMENT_BYTES};

/// Maximum distinct record files held in the relay's append transaction.
pub const MAX_SEGMENT_FILE_REFS: usize = 46;

/// The predecessor and referenced files of a validated data segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataSegment {
    /// The entry immediately preceding this segment on its stream.
    pub first_prev: EntryId,
    /// Distinct record files named by the segment.
    pub files: BTreeSet<Hex32>,
}

/// Check a nonempty run of data entries in one database and on one signer stream.
/// When `proposals_only` is set, every entry must be a proposal.
///
/// This checks the chain inside the run. The caller must check its first predecessor
/// against the stored head and independently authorize every signed entry.
///
/// # Errors
///
/// Returns the protocol field identifying an invalid run.
pub fn validate_data_segment<'a>(
    database: &str,
    entries: impl IntoIterator<Item = &'a SignedEntry>,
    proposals_only: bool,
) -> Result<DataSegment, &'static str> {
    let mut entries = entries.into_iter();
    let first = entries.next().ok_or(error_fields::ENTRIES)?;
    let first_header = first.header();
    if first_header.seq == 0 || (first_header.seq == 1 && first_header.prev != EntryId::ZERO) {
        return Err(error_fields::ENTRIES_SEQ);
    }
    let mut files = BTreeSet::new();
    let mut previous: Option<&SignedEntry> = None;
    let mut stream_kind = None;
    for entry in std::iter::once(first).chain(entries) {
        let SignedEntry::Data { header, body } = entry else {
            return Err(error_fields::ENTRIES);
        };
        if header.database_id.to_hex() != database
            || header.signer != first_header.signer
            || header.stream != first_header.stream
            || stream_kind.is_some_and(|kind| kind != body.stream)
            || (proposals_only && body.stream != StreamKind::Proposal)
            || (body.stream == StreamKind::Proposal
                && (body.file.is_some() || body.incorporated_from.is_some()))
        {
            return Err(error_fields::ENTRIES);
        }
        if let Some(prev) = previous {
            if prev.header().seq.checked_add(1) != Some(header.seq)
                || header.prev != prev.id()
                || header.time_ms <= prev.header().time_ms
            {
                return Err(error_fields::ENTRIES_SEQ);
            }
        }
        stream_kind = Some(body.stream);
        if let Some(file) = body.file {
            files.insert(file);
            if files.len() > MAX_SEGMENT_FILE_REFS {
                return Err(error_fields::ENTRIES);
            }
        }
        previous = Some(entry);
    }
    Ok(DataSegment {
        first_prev: first_header.prev,
        files,
    })
}

/// Parse and validate a proposal-only upload before granting it storage.
///
/// # Errors
///
/// Returns the protocol field identifying malformed framing, signatures, or entries.
pub fn parse_proposal_segment(
    database: &str,
    bytes: &[u8],
) -> Result<Vec<SignedEntry>, &'static str> {
    if bytes.len() as u64 > MAX_SEGMENT_BYTES {
        return Err(error_fields::ENTRIES);
    }
    let frames = segment_frames(bytes).ok_or(error_fields::ENTRIES)?;
    let entries = frames
        .into_iter()
        .map(SignedEntry::from_frame)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| error_fields::ENTRIES)?;
    validate_data_segment(database, &entries, true)?;
    Ok(entries)
}

//! Records of the spool in the store, and the note a captured write hands to it.

use super::super::body;

pub(in crate::storage::disk_backup::accepted) use disk_format::dto_store::{
    SpoolEntryMetaRow as Meta, SpoolStateRow as State,
};

/// One captured write, signed, as the commit hands it to the spool.
#[derive(Clone)]
pub(in crate::storage) struct Note {
    /// The sequence number the entry was signed with. It must be the next spool sequence.
    pub seq: u64,
    pub mutation_id: String,
    pub envelope: Vec<u8>,
    pub file: Option<Vec<u8>>,
    /// Extra sealed transfer blobs for a chunked file (after the manifest in `file`).
    pub extra_files: Vec<super::staged::StagedChunk>,
}

impl Note {
    pub(in crate::storage) fn byte_weight(&self) -> u64 {
        // Sealed chunks wait on disk; charge only their in-memory descriptors.
        let extras = (self.extra_files.len() as u64)
            .saturating_mul(std::mem::size_of::<super::staged::StagedChunk>() as u64);
        (self.envelope.len() as u64)
            .saturating_add(self.file.as_ref().map_or(0, Vec::len) as u64)
            .saturating_add(extras)
    }
}

pub(in crate::storage::disk_backup::accepted) const STATE_VERSION: u16 =
    disk_format::versions::SPOOL_STATE_VERSION;

/// The bytes of the length that starts an entry record's value (`disk_format`).
const HEAD_LEN: usize = disk_format::binary::SPOOL_ENTRY_HEADER_LEN_BYTES;

/// An entry record's value: a big-endian `u32` length, the meta as JSON, the signed entry.
pub(in crate::storage::disk_backup::accepted) fn encode_entry(
    meta: &Meta,
    signed: &[u8],
) -> Option<Vec<u8>> {
    let head = serde_json::to_vec(meta).ok()?;
    let len: [u8; HEAD_LEN] = u32::try_from(head.len()).ok()?.to_be_bytes();
    let mut out = Vec::with_capacity(HEAD_LEN + head.len() + signed.len());
    out.extend_from_slice(&len);
    out.extend_from_slice(&head);
    out.extend_from_slice(signed);
    Some(out)
}

pub(in crate::storage::disk_backup::accepted) fn decode_entry(
    value: &[u8],
) -> Option<(Meta, &[u8])> {
    let len: [u8; HEAD_LEN] = value.get(..HEAD_LEN)?.try_into().ok()?;
    let end = HEAD_LEN.checked_add(u32::from_be_bytes(len) as usize)?;
    let meta = serde_json::from_slice(value.get(HEAD_LEN..end)?).ok()?;
    Some((meta, value.get(end..)?))
}

pub(in crate::storage::disk_backup::accepted) fn spool_cap() -> u64 {
    lastdb_model::storage_policy::BACKUP_RESOURCES.durable_spool_bytes
}

pub(in crate::storage::disk_backup::accepted) fn sha_ok(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(in crate::storage::disk_backup::accepted) fn id_ok(id: &str) -> bool {
    body::mutation_id_ok(id)
}

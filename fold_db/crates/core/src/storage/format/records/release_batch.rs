//! Collect record, applied-delete, and alternate rows released from a schema.

use super::inv;
use super::ReleaseKind;
use crate::schema::types::SchemaError;
use crate::storage::current_keys::families::record_file_path;
use crate::storage::KvMutation;
use lastdb_model::record_space::RECORD_PREFIX;
use lastdb_model::record_value::StoredRecord;
use std::collections::BTreeSet;

#[derive(Default)]
pub(super) struct ReleasedBatch {
    pub(super) deletes: Vec<KvMutation>,
    pub(super) retired: BTreeSet<String>,
    pub(super) released: Vec<String>,
}

pub(super) fn collect_released_rows(
    keys: Vec<Vec<u8>>,
    stored: Vec<Option<Vec<u8>>>,
    kind: ReleaseKind,
) -> Result<ReleasedBatch, SchemaError> {
    let mut out = ReleasedBatch::default();
    for (key_bytes, value) in keys.into_iter().zip(stored) {
        let Some(value) = value else { continue };
        let hides = value.len() as u64;
        match kind {
            ReleaseKind::Records => {
                let key =
                    std::str::from_utf8(&key_bytes).map_err(|e| inv(format!("bad key: {e}")))?;
                if key.starts_with(RECORD_PREFIX) {
                    let record =
                        StoredRecord::decode(&value).map_err(|e| inv(format!("bad {key}: {e}")))?;
                    if let Some(version) = record.file_version {
                        let base = record_file_path(key, &version)?;
                        if let Some(chunks) = &record.file_chunks {
                            for index in 0..chunks.chunks.len() {
                                out.retired.insert(crate::storage::file_chunks::chunk_path(
                                    &base,
                                    index as u32,
                                ));
                            }
                        } else {
                            out.retired.insert(base);
                        }
                    }
                    out.released.push(key.to_owned());
                }
            }
            ReleaseKind::AppliedDeletes => {
                let key =
                    std::str::from_utf8(&key_bytes).map_err(|e| inv(format!("bad key: {e}")))?;
                if let Some(rec) = key
                    .strip_prefix(disk_format::kv::APPLIED_DELETE_FAMILY)
                    .and_then(|r| r.strip_prefix(':'))
                    .filter(|r| r.starts_with(RECORD_PREFIX))
                {
                    out.released.push(rec.to_owned());
                }
            }
            ReleaseKind::Alternates | ReleaseKind::InlineFiles => {}
        }
        out.deletes.push(KvMutation::trim(key_bytes, hides));
    }
    Ok(out)
}

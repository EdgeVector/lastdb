//! The size bound of a shared record.

use std::collections::{BTreeMap, HashMap};

use fold_db::record_replacement::{RecordExpectation, RecordReplacement, RecordTarget};
use fold_db::record_value::{RecordStamp, StoredRecord, MAX_RECORD_BYTES};
use fold_db::schema::types::SchemaError;
use serde_json::Value;

const AUTHOR_HEX_64: &str = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";

/// Enforce the deterministic shared-database 64 KiB `StoredRecord` cap using
/// maximum-width `u64::MAX` stamp fields and 64-hex authorship metadata.
///
/// Shared write, proposal and incorporation paths all run
/// this identical bound so an accepted shared write can never exceed the cap on
/// a receiver with a larger local sequence counter.
pub fn check_shared_record_size(
    target: &RecordTarget,
    fields: &HashMap<String, Value>,
) -> Result<(), SchemaError> {
    let fields: BTreeMap<String, Value> =
        fields.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    let stamp: RecordStamp = serde_json::from_str(
        r#"{"time_ms":18446744073709551615,"position":{"source_stream":"ffffffff-ffff-4fff-8fff-ffffffffffff","seq":18446744073709551615}}"#,
    )
    .map_err(|e| SchemaError::InvalidData(e.to_string()))?;
    let replacement = RecordReplacement {
        target: target.clone(),
        expected: RecordExpectation::Absent,
        fields,
        metadata: None,
        file: None,
        inline_file: None,
        file_chunks: None,
    };
    let mut stored = StoredRecord::replacement(replacement, stamp, None, true);
    stored.created_by = Some(AUTHOR_HEX_64.to_owned());
    stored.updated_by = Some(AUTHOR_HEX_64.to_owned());
    let encoded = stored
        .encode_uncapped()
        .map_err(|e| SchemaError::InvalidData(e.to_string()))?;
    if encoded.len() > MAX_RECORD_BYTES {
        return Err(SchemaError::RecordTooLarge {
            size: encoded.len(),
            limit: MAX_RECORD_BYTES,
        });
    }
    Ok(())
}

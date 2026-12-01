//! Decode shared record value payloads.

use std::collections::HashMap;

use fold_db::record_value::InlineWrite;
use serde_json::Value;

use crate::attachments::{self, FileSection};

const RECORD_WRAP_FIELDS: &str = "lastdb:record";
/// A value an older build wrapped beside the fields: the addresses of named
/// alternate keys. It is read past and dropped, never written.
const OLD_WRAP_ALTS: &str = "lastdb:alternates";

/// What a keyed read keeps of the live record.
pub(crate) struct Stored {
    pub(crate) revision: String,
    pub(crate) created_by: Option<String>,
}

/// Decoded record fields and attachment sections.
pub struct DecodedRecord {
    pub fields: HashMap<String, Value>,
    pub file: FileSection,
    pub inline: Option<InlineWrite>,
}

/// Decode non-empty record value JSON into fields and attachments.
pub fn decode_record_value(value: &[u8]) -> Result<Option<DecodedRecord>, String> {
    if value.is_empty() {
        return Ok(None);
    }
    let Value::Object(mut map) = serde_json::from_slice::<Value>(value)
        .map_err(|e| format!("record value is not JSON: {e}"))?
    else {
        return Err("record value is not a JSON object".into());
    };
    let file = attachments::take_file(&mut map)?;
    let inline = attachments::take_inline(&mut map)?;
    if map.contains_key(RECORD_WRAP_FIELDS) {
        let Some(Value::Object(fields_map)) = map.remove(RECORD_WRAP_FIELDS) else {
            return Err("wrapped record fields is not a JSON object".into());
        };
        map.remove(OLD_WRAP_ALTS);
        if !map.is_empty() {
            return Err("wrapped record value has unknown keys".into());
        }
        return Ok(Some(DecodedRecord {
            fields: fields_map.into_iter().collect(),
            file,
            inline,
        }));
    }
    if matches!(file, FileSection::Keep) && inline.is_none() {
        return Ok(Some(DecodedRecord {
            fields: map.into_iter().collect(),
            file,
            inline,
        }));
    }
    Err("attachment sections require the lastdb:record wrap".into())
}

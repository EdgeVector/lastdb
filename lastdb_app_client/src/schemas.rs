//! The schemas a node holds, as the `schemas` action of `POST /v1/x/databases` lists them.

use serde_json::Value;

use crate::error::{Error, Result};

/// One schema entry of the node's schema list. The fields are those of `LoadedSchema` in
/// `@lastdb/app-sdk`; `entry` is the whole JSON entry, for what the typed fields leave out
/// (`state`, `key_states`, and the rest the node reports).
#[derive(Debug, Clone, PartialEq)]
pub struct LoadedSchema {
    /// The schema name; empty when the entry has none.
    pub name: String,
    pub identity_hash: Option<String>,
    pub descriptive_name: Option<String>,
    pub owner_app_id: Option<String>,
    /// The field names; an entry with no list has none.
    pub fields: Vec<String>,
    /// The entry as the node sent it.
    pub entry: Value,
}

impl LoadedSchema {
    fn parse(entry: &Value) -> Self {
        let text = |name: &str| entry.get(name).and_then(Value::as_str).map(str::to_owned);
        Self {
            name: text("name").unwrap_or_default(),
            identity_hash: text("identity_hash"),
            descriptive_name: text("descriptive_name"),
            owner_app_id: text("owner_app_id"),
            fields: entry
                .get("fields")
                .and_then(Value::as_array)
                .map(|fields| {
                    fields
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default(),
            entry: entry.clone(),
        }
    }

    /// The entries of a `schemas` reply (`{ok, user_hash, schemas, count}`). An entry that is not an
    /// object is skipped, as `listSchemas()` does.
    pub(crate) fn parse_list(reply: &Value) -> Result<Vec<Self>> {
        let rows = reply
            .get("schemas")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::Unexpected(format!("the schemas reply has no list: {reply}")))?;
        Ok(rows
            .iter()
            .filter(|row| row.is_object())
            .map(Self::parse)
            .collect())
    }
}

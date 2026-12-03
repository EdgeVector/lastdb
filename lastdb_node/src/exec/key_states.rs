//! The state of each alternate key in the schema report.
//!
//! `GET /api/schemas` and `GET /api/schema/<name>` show, for a schema that has
//! alternate keys, `key_states`: one entry for each name a read can give in
//! `via` (a marked field). A key is `ready`, or `filling`
//! with `records_done` and `records_total` while LastDB computes it from the
//! records the schema held when the key was added or changed. A read through
//! a filling key waits for the fill. Nothing is pushed: an app that wants to
//! show progress reads the report again.

use serde_json::{json, Value};

use crate::host::Host;

/// Add `key_states` to each listed schema that has alternate keys.
pub(super) fn attach(host: &Host, mut rows: Vec<Value>) -> Vec<Value> {
    let Ok(store) = host.records() else {
        return rows;
    };
    let Ok(schemas) = store.schema_manager().get_schemas() else {
        return rows;
    };
    for row in &mut rows {
        let name = row.get("name").and_then(Value::as_str);
        let states = name
            .and_then(|name| schemas.get(name))
            .map(|schema| store.alternate_key_states(schema))
            .filter(|states| !states.is_empty());
        if let Some(states) = states {
            row["key_states"] = json!(states);
        }
    }
    rows
}

/// `key_states` of one schema, from its report row. Empty for a schema with no alternate key.
pub(super) fn of_schema(host: &Host, row: &Value) -> std::collections::BTreeMap<String, Value> {
    let name = row.get("name").and_then(Value::as_str);
    let states = host.records().ok().and_then(|store| {
        let schema = store.schema_manager().get_schema_metadata(name?).ok()??;
        Some(store.alternate_key_states(&schema))
    });
    states
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(k, v)| serde_json::to_value(v).ok().map(|v| (k, v)))
        .collect()
}

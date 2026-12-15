//! The state of each alternate key in the schema report.
//!
//! `GET /api/v1/schemas` and `GET /api/v1/schema/<name>` show, for a schema that has
//! alternate keys, `key_states`: one entry for each name a read can give in
//! `via` (a marked field). A key is `ready`, or `filling`
//! with `records_done` and `records_total` while LastDB computes it from the
//! records the schema held when the key was added or changed. A read through
//! a filling key waits for the fill. Nothing is pushed: an app that wants to
//! show progress reads the report again.

use std::collections::BTreeMap;

use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::Schema;
use lastdb_api::{AlternateKeyFill, SchemaAlternateKeyState};

/// `key_states` of one schema. Empty for a schema with no alternate key.
pub(super) fn of(store: &FoldDB, schema: &Schema) -> BTreeMap<String, SchemaAlternateKeyState> {
    store
        .alternate_key_states(schema)
        .into_iter()
        .map(|(name, key)| {
            let state = SchemaAlternateKeyState {
                state: if key.state == "filling" {
                    AlternateKeyFill::Filling
                } else {
                    AlternateKeyFill::Ready
                },
                records_done: key.records_done,
                records_total: key.records_total,
            };
            (name, state)
        })
        .collect()
}

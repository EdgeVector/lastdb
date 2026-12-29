//! Typed rows for `GET /api/v2/ops`. Built from a copy of the rows, then sorted.

use std::collections::BTreeMap;

use lastdb_api::{OpsCallRow, OpsSchemaRow};

use super::{CallRow, SchemaRow, CODES};

pub(super) fn call_row(row: &CallRow) -> OpsCallRow {
    let mut refused = BTreeMap::new();
    for (index, count) in row.refused.iter().copied().enumerate() {
        if count > 0 {
            refused.insert(CODES[index].to_owned(), count);
        }
    }
    OpsCallRow {
        caller: row.caller.as_str().to_owned(),
        client: non_empty(row.client.as_str()),
        call: row.call.as_str().to_owned(),
        count: row.count,
        items: row.items,
        total_ns: row.total_ns,
        mean_ns: None,
        slowest_ns: row.slowest_ns,
        read_phases: row.reads.as_ref().map(|reads| reads.all.clone()),
        refused,
    }
}

pub(super) fn schema_row(row: &SchemaRow) -> OpsSchemaRow {
    OpsSchemaRow {
        caller: row.caller.as_str().to_owned(),
        client: non_empty(row.client.as_str()),
        schema: row.schema.as_str().to_owned(),
        op: row.op.as_str().to_owned(),
        items: row.items,
        total_ns: row.total_ns,
    }
}

pub(super) fn sort_calls(calls: &mut [OpsCallRow]) {
    calls.sort_by(|left, right| {
        right
            .total_ns
            .cmp(&left.total_ns)
            .then(right.count.cmp(&left.count))
            .then(left.caller.cmp(&right.caller))
            .then(
                left.client
                    .as_deref()
                    .unwrap_or("")
                    .cmp(right.client.as_deref().unwrap_or("")),
            )
            .then(left.call.cmp(&right.call))
    });
}

pub(super) fn sort_schemas(schemas: &mut [OpsSchemaRow]) {
    schemas.sort_by(|left, right| {
        right
            .total_ns
            .cmp(&left.total_ns)
            .then(right.items.cmp(&left.items))
            .then(left.caller.cmp(&right.caller))
            .then(
                left.client
                    .as_deref()
                    .unwrap_or("")
                    .cmp(right.client.as_deref().unwrap_or("")),
            )
            .then(left.schema.cmp(&right.schema))
            .then(left.op.cmp(&right.op))
    });
}

fn non_empty(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_owned())
}

//! The change in the counts since the previous history sample. Each row keeps a mark: its
//! counts at the last sample, and the slowest request since then. A sample reports the rows
//! that changed and moves their marks forward, so one sample holds only the requests that
//! completed after the sample before it.

use std::collections::BTreeMap;
use std::sync::PoisonError;

use disk_format::dto_ops::{OpsCallSampleRow, OpsSchemaSampleRow, OpsWritePhasesSample};

use super::{CallRow, Ops, SchemaRow, CODES};

/// Typed delta returned by [`Ops::sample`] for `<home>/ops-history/` lines.
pub(crate) struct OpsSample {
    pub(crate) calls: Vec<OpsCallSampleRow>,
    pub(crate) schemas: Vec<OpsSchemaSampleRow>,
    pub(crate) write_phases: Option<OpsWritePhasesSample>,
}

/// The counts of one call row at the last sample, and its slowest request since then.
#[derive(Default)]
pub(super) struct CallMark {
    count: u64,
    items: u64,
    total_ns: u64,
    refused: [u64; 7],
    pub(super) recent_slowest_ns: u64,
}

impl Ops {
    /// The requests completed since the previous call, in the shape of `GET /api/v2/ops`. Only
    /// rows with a new request appear. `slowest_ns` of a call row and of a write phase is the
    /// slowest single value since the previous call. `write_phases` is `None` when no write
    /// committed since then.
    pub(crate) fn sample(&self) -> OpsSample {
        let mut tables = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let calls: Vec<OpsCallSampleRow> =
            tables.calls.iter_mut().filter_map(call_change).collect();
        let schemas: Vec<OpsSchemaSampleRow> = tables
            .schemas
            .iter_mut()
            .filter_map(schema_change)
            .collect();
        drop(tables);
        OpsSample {
            calls,
            schemas,
            write_phases: self.writes.sample(),
        }
    }
}

fn call_change(row: &mut CallRow) -> Option<OpsCallSampleRow> {
    let count = row.count.saturating_sub(row.mark.count);
    if count == 0 {
        return None;
    }
    let mut refused = BTreeMap::new();
    for (index, (now, then)) in row.refused.iter().zip(row.mark.refused).enumerate() {
        let added = now.saturating_sub(then);
        if added > 0 {
            refused.insert(CODES[index].to_owned(), added);
        }
    }
    let client = row.client.as_str();
    let sample = OpsCallSampleRow {
        caller: row.caller.as_str().to_owned(),
        client: (!client.is_empty()).then(|| client.to_owned()),
        call: row.call.as_str().to_owned(),
        count,
        total_ns: row.total_ns.saturating_sub(row.mark.total_ns),
        slowest_ns: row.mark.recent_slowest_ns,
        read_phases: row.reads.as_mut().map(|reads| reads.sample()),
        items: row.items.saturating_sub(row.mark.items),
        refused,
    };
    row.mark = CallMark {
        count: row.count,
        items: row.items,
        total_ns: row.total_ns,
        refused: row.refused,
        recent_slowest_ns: 0,
    };
    Some(sample)
}

fn schema_change(row: &mut SchemaRow) -> Option<OpsSchemaSampleRow> {
    let items = row.items.saturating_sub(row.mark.0);
    if items == 0 {
        return None;
    }
    let client = row.client.as_str();
    let sample = OpsSchemaSampleRow {
        caller: row.caller.as_str().to_owned(),
        client: (!client.is_empty()).then(|| client.to_owned()),
        schema: row.schema.as_str().to_owned(),
        op: row.op.as_str().to_owned(),
        items,
        total_ns: row.total_ns.saturating_sub(row.mark.1),
    };
    row.mark = (row.items, row.total_ns);
    Some(sample)
}

//! Name the mutation a refused `/app/v6/write` failed on.
//!
//! The engine's `cas_conflict` carries the expectation and the revision it
//! found. A create expects `<absent>` and conflicts only when a revision is
//! there (`exists`). A replace or a delete expects a revision: no revision
//! means `absent`, and a different revision means `revision`. The batch holds
//! each record once, so the schema and key select the mutation. No extra read
//! is added to tell those apart.

use fold_db::schema::types::KeyValue;
use lastdb_api::{CasConflictDetail, ErrorCode, ErrorDetail, ErrorReason, Key};

use crate::exec::reply::HostError;

const EXPECTED_ABSENT: &str = "<absent>";

/// The schema and storage key of one mutation, in request order.
pub(super) struct WrittenKey {
    pub schema: String,
    pub key: String,
}

/// Replace an engine compare-and-set refusal with the app API's conflict.
/// Any other error is returned as it arrived.
pub(super) fn name_conflict(error: HostError, written: &[WrittenKey]) -> HostError {
    let Some(ErrorDetail::CasConflict(conflict)) = error.detail.as_deref() else {
        return error;
    };
    let Some(reason) = conflict_reason(conflict) else {
        return HostError::new(
            ErrorCode::Conflict,
            "the condition for this write does not hold",
        );
    };
    match conflict_index(conflict, written) {
        Some(index) => conflict_error(index, reason),
        None => HostError::new(ErrorCode::Conflict, sentence(reason)).with_reason(reason),
    }
}

pub(super) fn conflict_error(index: usize, reason: ErrorReason) -> HostError {
    let sentence = sentence(reason);
    HostError::new(ErrorCode::Conflict, format!("mutation {index}: {sentence}"))
        .at(index)
        .with_reason(reason)
}

const fn sentence(reason: ErrorReason) -> &'static str {
    match reason {
        ErrorReason::Exists => "a record already holds the key",
        ErrorReason::Absent => "no record holds the key",
        ErrorReason::Revision => "the record is at another revision",
        ErrorReason::Unknown => "the write condition failed",
    }
}

/// `expected` and `actual` are enough. `<absent>` with a revision is a create
/// that found a record. No `actual` is a replace or delete that found
/// none. Any other found revision is a different revision.
fn conflict_reason(conflict: &CasConflictDetail) -> Option<ErrorReason> {
    let expected = conflict.expected.as_str();
    match conflict.actual.as_deref() {
        Some(_) if expected == EXPECTED_ABSENT => Some(ErrorReason::Exists),
        None if expected != EXPECTED_ABSENT => Some(ErrorReason::Absent),
        Some(found) if expected != EXPECTED_ABSENT && found != expected => {
            Some(ErrorReason::Revision)
        }
        _ => None,
    }
}

fn conflict_index(conflict: &CasConflictDetail, written: &[WrittenKey]) -> Option<usize> {
    let (schema, key) = (conflict.schema.as_str(), &conflict.key);
    written
        .iter()
        .position(|item| item.schema == schema && same_key(&item.key, key))
        .or_else(|| unique_hash(schema, key, written))
}

fn same_key(written: &str, key: &Key) -> bool {
    serde_json::from_str::<KeyValue>(written)
        .is_ok_and(|item| item.hash == key.hash && item.range == key.range)
}

/// The engine stores the canonical range. When that string differs from the
/// request and only one mutation in the schema has this hash, it is that one.
fn unique_hash(schema: &str, key: &Key, written: &[WrittenKey]) -> Option<usize> {
    let mut found = None;
    for (index, item) in written.iter().enumerate() {
        if item.schema != schema {
            continue;
        }
        let Ok(item_key) = serde_json::from_str::<KeyValue>(&item.key) else {
            continue;
        };
        if item_key.hash != key.hash {
            continue;
        }
        if found.is_some() {
            return None;
        }
        found = Some(index);
    }
    found
}

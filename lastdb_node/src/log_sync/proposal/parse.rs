//! Parse, validate, and canonicalize member proposal documents.

use std::collections::HashMap;

use fold_db::fold_db_core::FoldDB;
use fold_db::record_replacement::RecordTarget;
use fold_db::schema::types::KeyValue;
use mutation_log::{IntentExpected, ProposalChange, ProposalDocument, ProposalIntent, ProposalKey};
use serde_json::Value;

use super::ContributionError;

const BODY_MAX: usize = 64 * 1024;
const NAMESPACE_MAX: usize = 128;

pub(super) struct Proposed {
    pub(super) namespace: String,
    hash: String,
    range: Option<String>,
    pub(super) record_key: String,
    pub(super) change: ProposalChange,
}

/// Read the submitted proposal document onto the proposal record convention.
pub(super) fn parse(body: &[u8]) -> Result<Proposed, ContributionError> {
    let document: ProposalDocument =
        serde_json::from_slice(body).map_err(|_| ContributionError::Invalid)?;
    let ProposalKey { hash, range } = document.key_value;
    let record_key =
        mutation_log::join_record_key(&hash, range.as_deref()).ok_or(ContributionError::Invalid)?;
    let namespace = document.schema;
    if namespace.is_empty()
        || namespace.len() > NAMESPACE_MAX
        || record_key.is_empty()
        || record_key.len() > usize::from(u16::MAX)
    {
        return Err(ContributionError::Invalid);
    }
    Ok(Proposed {
        namespace,
        hash,
        range,
        record_key,
        change: document.change,
    })
}

/// Name the record by the replica's schema: its canonical key.
/// A replica that holds no schema yet takes the proposal as written; the owner
/// checks it against its own schemas.
pub(super) fn canonicalize_proposed(
    store: &FoldDB,
    proposed: &mut Proposed,
) -> Result<(), ContributionError> {
    let declared = store
        .schema_manager()
        .get_schema_metadata(&proposed.namespace)
        .map_err(|_| ContributionError::Unavailable)?
        .is_some();
    if !declared {
        let has_store_schemas = !store
            .schema_manager()
            .get_schemas()
            .map_err(|_| ContributionError::Unavailable)?
            .is_empty();
        if has_store_schemas {
            return Err(ContributionError::Invalid);
        }
        return check_proposed_size(None, proposed);
    }
    proposed.record_key = shared_record::canonical_record_key(
        store,
        &proposed.namespace,
        &proposed.hash,
        proposed.range.as_deref(),
    )
    .map_err(|_| ContributionError::Invalid)?;
    check_proposed_size(Some(store), proposed)
}

fn check_proposed_size(
    store: Option<&FoldDB>,
    proposed: &Proposed,
) -> Result<(), ContributionError> {
    let Some(map) = proposed.change.record() else {
        return Ok(());
    };
    let key = if let Some(store) = store {
        shared_record::key_value(store, &proposed.namespace, &proposed.record_key)
            .map_err(|_| ContributionError::Invalid)?
    } else {
        KeyValue::new(Some(proposed.hash.clone()), proposed.range.clone())
    };
    let target = RecordTarget {
        schema: proposed.namespace.clone(),
        key,
    };
    let fields: HashMap<String, Value> = map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    shared_record::check_shared_record_size(&target, &fields)
        .map_err(|_| ContributionError::Invalid)
}

/// The publisher decision envelope that goes into the signed proposal.
pub(super) fn envelope(
    proposed: &Proposed,
    expected: IntentExpected,
) -> Result<Vec<u8>, ContributionError> {
    let intent = ProposalIntent {
        expected,
        mutation_type: proposed.change.mutation_type(),
        record: proposed.change.record().cloned(),
    };
    let value = serde_json::to_vec(&intent).map_err(|_| ContributionError::Invalid)?;
    if value.len() > BODY_MAX {
        return Err(ContributionError::Invalid);
    }
    Ok(value)
}

//! Relay-side access gating from the grant index (see `docs/designs/relay-protocol.md`).

use mutation_log::{
    verify_birth, verify_publisher_grant, DatabaseId, GrantState, Hex32, NodeKey, Operation,
    Refused, SignedEntry,
};
use serde_json::Value;

use relay_protocol::error_fields;

use crate::error::{ApiError, ApiResult};
use crate::grant_index::{Birth, GrantIndex};
use crate::store::now_ms;

/// Verified side effects to fold into the index once the batch is stored.
pub(crate) struct AppendPlan {
    birth: Option<Birth>,
    grants: Vec<SignedEntry>,
}

impl AppendPlan {
    pub(crate) fn commit(self, index: &mut GrantIndex, db: DatabaseId) {
        if let Some(birth) = self.birth {
            index.install_birth(db, birth);
        }
        for grant in &self.grants {
            index.apply_grant(&db, grant);
        }
    }
}

/// Parse a lowercase-hex id from a request or header.
pub(crate) fn parse_id(s: &str, field: &str) -> ApiResult<Hex32> {
    Hex32::from_hex(&s.to_ascii_lowercase()).map_err(|_| ApiError::invalid(field))
}

/// Decode opaque entry JSON into signed entries (needed to read kind/stream).
pub(crate) fn parse_entries(entries: &[Value]) -> ApiResult<Vec<SignedEntry>> {
    entries
        .iter()
        .map(|v| {
            serde_json::from_value(v.clone()).map_err(|_| ApiError::invalid(error_fields::ENTRIES))
        })
        .collect()
}

/// Ask the one admission rule (`mutation_log::admit`) with this relay's birth and grants, at
/// this relay's clock. This relay keeps no admission rule of its own.
pub(crate) fn admit(
    index: &GrantIndex,
    db: &DatabaseId,
    caller: &NodeKey,
    operation: Operation<'_>,
) -> ApiResult<()> {
    let birth = index.birth(db);
    admit_with(index, db, caller, birth, operation)
}

fn admit_with(
    index: &GrantIndex,
    db: &DatabaseId,
    caller: &NodeKey,
    birth: Option<Birth>,
    operation: Operation<'_>,
) -> ApiResult<()> {
    let none = GrantState::empty();
    let grants = index.grants(db).unwrap_or(&none);
    let owner = birth.map(|birth| birth.owner);
    mutation_log::admit(caller, owner.as_ref(), grants, now_ms(), operation).map_err(|refused| {
        ApiError::forbidden(match refused {
            Refused::NoOwner | Refused::OwnerOnly => error_fields::PUBLISHER,
            Refused::Signer => error_fields::ENTRIES_NODE_KEY,
            Refused::Role => error_fields::ROLE,
        })
    })
}

/// Gate `log.append` of entries: each entry is admitted by the one rule. The birth a batch
/// brings for a database with none yet is the birth its other entries are admitted under. The
/// owner's grants are verified here and folded into the index once the batch is stored.
pub(crate) fn authorize_append(
    index: &GrantIndex,
    db: &DatabaseId,
    caller: &NodeKey,
    entries: &[SignedEntry],
) -> ApiResult<AppendPlan> {
    if entries.is_empty() {
        return Err(ApiError::invalid(error_fields::ENTRIES));
    }
    let birth_in_batch = batch_birth(db, entries)?;
    let known = index.birth(db);
    if let (Some(known), Some(batch)) = (known, birth_in_batch) {
        if known != batch {
            return Err(ApiError::forbidden(error_fields::ENTRIES_BIRTH));
        }
    }
    let batch_birth = known.or(birth_in_batch);
    let mut grants = Vec::new();
    for entry in entries {
        let owner = if matches!(entry, SignedEntry::Birth { .. }) {
            known
        } else {
            batch_birth
        };
        if let (SignedEntry::Grant { .. }, Some(owner)) = (entry, owner) {
            if *caller == owner.owner && entry.header().node_key == *caller {
                verify_publisher_grant(db, &owner.owner, entry).map_err(field_error)?;
            }
        }
        admit_with(index, db, caller, owner, Operation::Deposit(entry))?;
        if let (SignedEntry::Grant { .. }, Some(_)) = (entry, owner) {
            grants.push(entry.clone());
        }
    }
    let birth = known.is_none().then_some(birth_in_batch).flatten();
    Ok(AppendPlan { birth, grants })
}

fn batch_birth(db: &DatabaseId, entries: &[SignedEntry]) -> ApiResult<Option<Birth>> {
    let mut found: Option<Birth> = None;
    for entry in entries {
        if !matches!(entry, SignedEntry::Birth { .. }) {
            continue;
        }
        let birth = verify_birth(db, entry).map_err(field_error)?;
        if found.is_some_and(|f| f != birth) {
            return Err(ApiError::invalid(error_fields::ENTRIES_BIRTH));
        }
        found = Some(birth);
    }
    Ok(found)
}

fn field_error(field: &'static str) -> ApiError {
    ApiError::invalid(field)
}

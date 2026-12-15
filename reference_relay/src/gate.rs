//! Relay-side access gating from the grant index (see `docs/designs/relay-protocol.md`).

use mutation_log::{
    verify_creation, verify_owner_grant, DatabaseId, GrantState, Hex32, NodeKey, Operation,
    Refused, SignedEntry,
};

use relay_protocol::error_fields;

use crate::error::{ApiError, ApiResult};
use crate::grant_index::{Creation, GrantIndex};
use crate::store::now_ms;

/// Verified side effects to fold into the index once the batch is stored.
pub(crate) struct AppendPlan {
    creation: Option<Creation>,
    grants: Vec<SignedEntry>,
}

impl AppendPlan {
    pub(crate) fn creation(&self) -> Option<Creation> {
        self.creation
    }

    pub(crate) fn commit(self, index: &mut GrantIndex, db: DatabaseId) {
        if let Some(creation) = self.creation {
            index.install_creation(db, creation);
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

/// Ask the one admission rule (`mutation_log::admit`) with this relay's creation and grants, at
/// this relay's clock. This relay keeps no admission rule of its own.
pub(crate) fn admit(
    index: &GrantIndex,
    db: &DatabaseId,
    caller: &NodeKey,
    operation: Operation<'_>,
) -> ApiResult<()> {
    let creation = index.creation(db);
    admit_with(index, db, caller, creation, operation)
}

fn admit_with(
    index: &GrantIndex,
    db: &DatabaseId,
    caller: &NodeKey,
    creation: Option<Creation>,
    operation: Operation<'_>,
) -> ApiResult<()> {
    let none = GrantState::empty();
    let grants = index.grants(db).unwrap_or(&none);
    let owner = creation.map(|creation| creation.owner);
    mutation_log::admit(caller, owner.as_ref(), grants, now_ms(), operation).map_err(|refused| {
        ApiError::forbidden(match refused {
            Refused::NoOwner | Refused::OwnerOnly => error_fields::OWNER,
            Refused::Signer => error_fields::ENTRIES_SIGNER,
            Refused::Role => error_fields::ROLE,
        })
    })
}

/// Gate `log.append` of entries: each entry is admitted by the one rule. The creation a batch
/// brings for a database with none yet is the creation its other entries are admitted under. The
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
    let creation_in_batch = batch_creation(db, entries)?;
    let known = index.creation(db);
    if let (Some(known), Some(batch)) = (known, creation_in_batch) {
        if known != batch {
            return Err(ApiError::forbidden(error_fields::ENTRIES_CREATION));
        }
    }
    let batch_creation = known.or(creation_in_batch);
    let mut grants = Vec::new();
    for entry in entries {
        let owner = if matches!(entry, SignedEntry::Creation { .. }) {
            known
        } else {
            batch_creation
        };
        admit_with(index, db, caller, owner, Operation::Deposit(entry))?;
        if let (SignedEntry::Grant { .. }, Some(owner)) = (entry, owner) {
            verify_owner_grant(db, &owner.owner, entry).map_err(field_error)?;
            grants.push(entry.clone());
        }
    }
    let creation = known.is_none().then_some(creation_in_batch).flatten();
    Ok(AppendPlan { creation, grants })
}

fn batch_creation(db: &DatabaseId, entries: &[SignedEntry]) -> ApiResult<Option<Creation>> {
    let mut found: Option<Creation> = None;
    for entry in entries {
        if !matches!(entry, SignedEntry::Creation { .. }) {
            continue;
        }
        let creation = verify_creation(db, entry).map_err(field_error)?;
        if found.is_some_and(|f| f != creation) {
            return Err(ApiError::invalid(error_fields::ENTRIES_CREATION));
        }
        found = Some(creation);
    }
    Ok(found)
}

fn field_error(field: &'static str) -> ApiError {
    ApiError::invalid(field)
}

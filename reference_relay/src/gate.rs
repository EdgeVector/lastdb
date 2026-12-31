//! Relay-side access gating from the grant index (see `docs/designs/relay-protocol.md`).

use mutation_log::{DatabaseId, GrantState, Hex32, NodeKey, Operation, Refused};
use relay_protocol::error_fields;

use crate::error::{ApiError, ApiResult};
use crate::grant_index::GrantIndex;
use crate::store::now_ms;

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
    let none = GrantState::empty();
    let grants = index.grants(db).unwrap_or(&none);
    let owner = index.creation(db).map(|creation| creation.owner);
    mutation_log::admit(caller, owner.as_ref(), grants, now_ms(), operation).map_err(|refused| {
        ApiError::forbidden(match refused {
            Refused::NoOwner | Refused::OwnerOnly => error_fields::OWNER,
            Refused::Signer => error_fields::ENTRIES_SIGNER,
            Refused::Role => error_fields::ROLE,
        })
    })
}

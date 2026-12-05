//! Versioned control messages only: no HTTP routing, handlers or runtime registration.

use app_identity_crypto::VerifyingKey;
use serde::{Deserialize, Serialize};

use crate::{
    storage, ContractError, EntryHash, Hex32, Lane, NodeKey, Scope, Signed, SignedEntry,
    StatementBody, StreamRef, MAX_GRANT_PROOFS, U64,
};

#[path = "api_identity.rs"]
mod identity;
#[path = "api_read.rs"]
mod read;
#[path = "api_reply.rs"]
mod reply;
#[path = "api_request.rs"]
mod request;
#[path = "api_url.rs"]
mod url;
pub use identity::MAX_CONTROL_REQUEST_LIFETIME_MS;
pub use read::*;
pub use reply::*;
pub use url::*;

/// Requested finite capacity; the service chooses the account allocation generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllocationIntent {
    /// Ordinary or owner-authorized maintenance capacity, checked by existing policy.
    pub purpose: storage::AllocationPurpose,
    /// Complete requested finite slot capacities, not a reusable byte allowance.
    pub slot_capacities: Vec<U64>,
    /// Requested exclusive end of new authorization, capped by service policy and grants.
    pub requested_not_after_ms: U64,
}

/// Closed operation names shared by future adapters; no operation changes quota rules.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ControlOperation {
    /// Recover a lost allocation reply without creating another reservation.
    LookupAllocation {
        /// Original Allocate envelope id; lookup remains scoped to this authenticated subject.
        original_request_id: Hex32,
    },
    /// Register only this requesting node's signed, expiring contact.
    RegisterContact {
        /// Exact self-signed contact; it grants no database permission.
        contact: Signed<crate::discovery::ContactBody>,
    },
    /// Discover a bounded permission-checked page of current contacts.
    DiscoverContacts {
        /// Opaque continuation token for this scope only.
        after: Option<String>,
        /// Maximum contacts requested, subject to raw control-byte bounds.
        limit: U64,
    },
    /// Reserve a finite set of account slots using the authoritative account CAS.
    Allocate {
        /// Finite requested capacity; the service supplies its generation.
        intent: AllocationIntent,
    },
    /// Bind and prepare one exact immutable upload using the existing slot authorities.
    PrepareUpload {
        /// Exact intended upload; provider initiation remains service-owned.
        intent: Box<storage::UploadIntent>,
    },
    /// Issue only exact multipart-part credentials from a previously persisted plan.
    AuthorizeParts {
        /// Existing exact slot with its durable multipart identity.
        slot: storage::SlotId,
        /// Sorted unique one-based part numbers, never an unrestricted upload id.
        part_numbers: Vec<U64>,
        /// Requested URL end, capped by slot/allocation/current grant authorization.
        requested_not_after_ms: U64,
    },
    /// Verify and finalize the already bound exact object or log publication.
    Finalize {
        /// Already bound exact slot whose upload is being completed.
        slot: storage::SlotId,
    },
    /// Reconcile this subject's exact prior operation, including after grant expiry.
    Reconcile {
        /// Exact previous slot; this grants no general inventory access.
        slot: storage::SlotId,
    },
    /// Discover published manifests through bounded, permission-checked R2 listing.
    Inventory {
        /// Independent stored-log inventory; both lanes require current database read access.
        lane: Lane,
        /// Optional exact author/device filter within the request's database.
        stream: Option<StreamRef>,
        /// Opaque service cursor; never a caller-supplied object URL or prefix.
        after: Option<String>,
        /// Maximum items requested, also subject to the encoded reply-byte limit.
        limit: U64,
    },
    /// Fetch the signed commit statement from a logical gossip hint, before resolving bytes.
    GetPublication {
        /// Exact immutable identity; its scope and lane are independently authorized.
        file: crate::FileIdentity,
    },
    /// Resolve one permanent authorized identity into a short-lived direct read URL.
    ResolveRead {
        /// Exact provider object/version, not a caller-selected hostname.
        object: storage::PhysicalObject,
        /// Exact verified publication or snapshot reference required for this object.
        evidence: ReadEvidence,
        /// Requested exclusive URL end, capped by the current recipient grant.
        requested_not_after_ms: U64,
    },
}

/// Signed request; every authorization and identity field is covered by the signature.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlRequest {
    /// Exact account/database/transport epoch being operated on.
    pub scope: Scope,
    /// Authenticated original subject; an adapter must verify this node's signature.
    pub subject_node_key: NodeKey,
    /// Stable idempotency identity, never changed merely because a reply was lost.
    pub request_id: Hex32,
    /// Exclusive control-envelope deadline; fresh envelopes may reconcile the same durable work.
    pub not_after_ms: U64,
    /// Pinned canonical birth identity for this scope.
    pub birth_hash: EntryHash,
    /// Sorted unique hashes of the supplied locator-free grant attestations.
    pub grant_attestation_hashes: Vec<Hex32>,
    /// Exact request vocabulary, not an open-ended JSON extension map.
    pub operation: ControlOperation,
}

impl StatementBody for ControlRequest {
    const DOMAIN: &'static str = "lastdb-r2-gossip-control-request-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.check_fields()?;
        if self.request_id == Hex32::ZERO || self.request_id != self.derived_request_id()? {
            return Err(ContractError::Invalid("control.request_id"));
        }
        Ok(())
    }
}

impl ControlRequest {
    pub(super) fn check_fields(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        crate::auth::verifying_node_key(self.subject_node_key)?;
        if self.birth_hash == Hex32::ZERO || self.not_after_ms.get() == 0 {
            return Err(ContractError::Invalid("control.identity"));
        }
        if self.grant_attestation_hashes.len() > MAX_GRANT_PROOFS
            || self.grant_attestation_hashes.contains(&Hex32::ZERO)
            || !self
                .grant_attestation_hashes
                .windows(2)
                .all(|p| p[0] < p[1])
        {
            return Err(ContractError::Invalid("control.grant_attestations"));
        }
        request::check_operation(self)
    }
}

/// Original birth/grant envelopes are outside the signed JCS request body.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlAuthorizationBundle {
    /// Node-signed exact operation and authorization commitments.
    pub request: Signed<ControlRequest>,
    /// Original signed birth matching both the request and the active profile.
    pub birth: SignedEntry,
    /// Supplied positive proofs, each including original envelopes aside its attestation.
    pub grants: Vec<crate::auth::AuthorizationProof>,
}

/// Authenticate and bind a control request; current role/state/quota remain separate checks.
pub fn verify_control_bundle(
    expected_scope: &Scope,
    expected_birth_hash: EntryHash,
    bundle: &ControlAuthorizationBundle,
    issuer: &VerifyingKey,
    upper_now_ms: U64,
) -> Result<mutation_log::GrantState, ContractError> {
    let request = &bundle.request.body;
    bundle
        .request
        .verify(&crate::auth::verifying_node_key(request.subject_node_key)?)?;
    request.check_lifetime(upper_now_ms)?;
    let birth_hash =
        mutation_log::entry_hash(&bundle.birth).map_err(|_| ContractError::Encoding)?;
    if request.scope != *expected_scope
        || request.birth_hash != expected_birth_hash
        || birth_hash != expected_birth_hash
        || bundle.grants.len() > MAX_GRANT_PROOFS
    {
        return Err(ContractError::Invalid("control.authorization.binding"));
    }
    let mut hashes = bundle
        .grants
        .iter()
        .map(|proof| proof.publication.digest())
        .collect::<Result<Vec<_>, _>>()?;
    hashes.sort();
    if hashes != request.grant_attestation_hashes {
        return Err(ContractError::Invalid("control.authorization.proofs"));
    }
    crate::auth::verified_grants(expected_scope, &bundle.birth, &bundle.grants, issuer)
}

/// Stable refusal codes; raw provider errors and URLs never become error messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalCode {
    /// Unsupported protocol major or revision; no silent legacy fallback.
    Version,
    /// Malformed request or self-contained field binding.
    Invalid,
    /// Identity, signature or operation permission was not established.
    Unauthorized,
    /// Current grant or upload authorization has reached its exclusive end.
    Expired,
    /// Authoritative paid storage capacity is unavailable.
    Quota,
    /// Retry the same operation after reconciling a competing conditional transition.
    Conflict,
    /// Exact requested authorized identity is absent.
    NotFound,
    /// A durable boundary rejects resurrection of retired history or state.
    Retired,
    /// Progress requires an explicit missing dependency or maintenance action.
    Blocked,
    /// Transient provider/service failure; retry this stable request identity.
    Retry,
}

/// Bounded refusal vocabulary independent of an HTTP status or transport error format.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Refusal {
    /// Stable machine-readable category.
    pub code: RefusalCode,
    /// Optional public field path; never a raw error, credential or download URL.
    pub field: Option<String>,
    /// Advisory minimum delay only for retry, conflict or blocked responses.
    pub retry_after_ms: Option<U64>,
}

impl Refusal {
    /// Validate the bounded error surface without inventing an automatic repair policy.
    pub fn check(&self) -> Result<(), ContractError> {
        if self.field.as_ref().is_some_and(|field| {
            field.is_empty()
                || field.len() > 128
                || !field
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._[]".contains(&b))
        }) || self.retry_after_ms.is_some_and(|delay| delay.get() == 0)
            || (self.retry_after_ms.is_some()
                && !matches!(
                    self.code,
                    RefusalCode::Retry | RefusalCode::Conflict | RefusalCode::Blocked
                ))
            || (self.code == RefusalCode::Retry && self.retry_after_ms.is_none())
        {
            return Err(ContractError::Invalid("control.refusal"));
        }
        Ok(())
    }
}

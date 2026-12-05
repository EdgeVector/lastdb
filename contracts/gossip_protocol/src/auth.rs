//! Locator-free grant evidence and challenged time statements. No clock or I/O.

use app_identity_crypto::VerifyingKey;
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use mutation_log::{GrantBody, GrantState, Grantee, Operation, Role};
use serde::{Deserialize, Serialize};

use crate::{
    ContractError, DatabaseId, EntryHash, Hex32, Lane, NodeKey, Scope, Signed, SignedEntry,
    StatementBody, MAX_GRANT_PROOFS, U64,
};

/// Maximum age of a challenged time sample, measured since receipt.
pub const MAX_TIME_SAMPLE_AGE_MS: u64 = 15 * 60 * 1_000;
/// Largest accepted round trip or issuer clock-error bound.
pub const MAX_TIME_UNCERTAINTY_MS: u64 = 60 * 1_000;

/// ExeMem's signed, locator-free evidence that an owner grant was published.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantPublication {
    /// Account, database and replication epoch covered by this proof.
    pub scope: Scope,
    /// Database owner established by the signed birth.
    pub owner_node_key: NodeKey,
    /// Canonical hash of the original birth envelope.
    pub birth_hash: EntryHash,
    /// Canonical hash of the original grant envelope.
    pub grant_hash: EntryHash,
    /// Exact grantee from the signed grant.
    pub grantee: Grantee,
    /// Exact role from the signed grant.
    pub role: Role,
    /// Exclusive grant end, independent of the owner's renewal intent.
    pub until_ms: U64,
    /// Digest of the publication statement that covered this grant.
    pub publication_statement_hash: Hex32,
}

impl StatementBody for GrantPublication {
    const DOMAIN: &'static str = "lastdb-r2-grant-publication-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        verifying_node_key(self.owner_node_key)?;
        if self.until_ms.get() == 0
            || [
                self.birth_hash,
                self.grant_hash,
                self.publication_statement_hash,
            ]
            .contains(&Hex32::ZERO)
        {
            return Err(ContractError::Invalid("grant.until_ms"));
        }
        Ok(())
    }
}

/// Original envelopes remain outside the JCS-signed attestation body.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthorizationProof {
    /// Original signed database birth; never implicitly imported into history.
    pub birth: SignedEntry,
    /// Original owner-signed grant; never implicitly imported into history.
    pub grant: SignedEntry,
    /// Locator-free publication attestation over their canonical hashes.
    pub publication: Signed<GrantPublication>,
}

/// A grant whose original signatures and publication evidence were checked.
#[derive(Clone, Debug)]
pub struct VerifiedGrant {
    /// Owner from the verified birth.
    pub owner_node_key: NodeKey,
    /// Canonical grant hash, useful for binding publication admission.
    pub grant_hash: EntryHash,
    /// Original grant body used by the canonical grant union.
    pub grant: GrantBody,
}

/// Verify a birth using the existing self-certifying database identity rule.
pub fn verified_birth_owner(
    database_id: DatabaseId,
    birth: &SignedEntry,
) -> Result<NodeKey, ContractError> {
    let owner = mutation_log::verify_birth(&database_id, birth)
        .map(|birth| birth.owner)
        .map_err(|_| ContractError::Invalid("authorization.birth"))?;
    verifying_node_key(owner)?;
    Ok(owner)
}

/// Verify signatures and field bindings, without applying a current-time policy.
pub fn verify_authorization(
    scope: &Scope,
    expected_birth_hash: EntryHash,
    proof: &AuthorizationProof,
    issuer: &VerifyingKey,
) -> Result<VerifiedGrant, ContractError> {
    scope.check()?;
    proof.publication.verify(issuer)?;
    let statement = &proof.publication.body;
    let owner = verified_birth_owner(scope.database_id, &proof.birth)?;
    mutation_log::verify_publisher_grant(&scope.database_id, &owner, &proof.grant)
        .map_err(|_| ContractError::Invalid("authorization.grant"))?;
    let birth_hash = canonical_hash(&proof.birth)?;
    let grant_hash = canonical_hash(&proof.grant)?;
    let SignedEntry::Grant { body, .. } = &proof.grant else {
        return Err(ContractError::Invalid("authorization.grant.kind"));
    };
    if statement.scope != *scope
        || statement.owner_node_key != owner
        || birth_hash != expected_birth_hash
        || statement.birth_hash != birth_hash
        || statement.grant_hash != grant_hash
        || statement.grantee != body.grantee
        || statement.role != body.role
        || statement.until_ms.get() != body.until_ms
    {
        return Err(ContractError::Invalid("authorization.binding"));
    }
    Ok(VerifiedGrant {
        owner_node_key: owner,
        grant_hash,
        grant: body.clone(),
    })
}

/// Rebuild only the supplied positive proofs; completeness is unnecessary.
pub fn verified_grants(
    scope: &Scope,
    birth: &SignedEntry,
    proofs: &[AuthorizationProof],
    issuer: &VerifyingKey,
) -> Result<GrantState, ContractError> {
    if proofs.len() > MAX_GRANT_PROOFS {
        return Err(ContractError::Invalid("authorization.proofs"));
    }
    let owner = verified_birth_owner(scope.database_id, birth)?;
    let birth_hash = canonical_hash(birth)?;
    let mut grants = GrantState::empty();
    for proof in proofs {
        let verified = verify_authorization(scope, birth_hash, proof, issuer)?;
        if verified.owner_node_key != owner {
            return Err(ContractError::Invalid("authorization.owner"));
        }
        grants.apply_grant(&verified.grant);
    }
    Ok(grants)
}

/// Gate every outbound disclosure using the recipient's current permission.
///
/// Both lanes expose only original encrypted envelopes to active readers. Only
/// the owner decrypts/settles proposals. Private moderation state is a separate gate.
pub fn authorize_recipient(
    scope: &Scope,
    birth: &SignedEntry,
    recipient: NodeKey,
    _lane: Lane,
    proofs: &[AuthorizationProof],
    upper_now_ms: U64,
    issuer: &VerifyingKey,
) -> Result<(), ContractError> {
    scope.check()?;
    let owner = verified_birth_owner(scope.database_id, birth)?;
    verifying_node_key(recipient)?;
    if recipient == owner {
        return Ok(());
    }
    let grants = verified_grants(scope, birth, proofs, issuer)?;
    mutation_log::admit(
        &recipient,
        Some(&owner),
        &grants,
        upper_now_ms.get(),
        Operation::Read,
    )
    .map_err(|_| ContractError::Invalid("authorization.read"))
}

/// Request a fresh time sample without requiring a previously trusted clock.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeRequest {
    /// Deployment/account/database epoch to which the sample is bound.
    pub scope: Scope,
    /// Node that generated and retains the outstanding challenge.
    pub requester_node_key: NodeKey,
    /// Unpredictable 32-byte challenge, consumed after a matching response.
    pub challenge: Hex32,
}

impl StatementBody for TimeRequest {
    const DOMAIN: &'static str = "lastdb-r2-time-request-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        verifying_node_key(self.requester_node_key)?;
        nonzero_challenge(self.challenge)
    }
}

/// Authenticate a time request using its claimed LastDB node key.
pub fn verify_time_request(request: &Signed<TimeRequest>) -> Result<(), ContractError> {
    request.verify(&verifying_node_key(request.body.requester_node_key)?)
}

/// A fresh ExeMem clock statement; historical publication time cannot substitute.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeSample {
    /// Exact outstanding request, including requester and challenge.
    pub request: TimeRequest,
    /// Issuer clock estimate in Unix milliseconds.
    pub server_time_ms: U64,
    /// Conservative bound on the issuer clock's absolute error.
    pub server_error_ms: U64,
}

impl StatementBody for TimeSample {
    const DOMAIN: &'static str = "lastdb-r2-time-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.request.check()?;
        if self.server_error_ms.get() > MAX_TIME_UNCERTAINTY_MS {
            return Err(ContractError::Invalid("time.server_error_ms"));
        }
        Ok(())
    }
}

/// Verify the signed response against the exact still-outstanding local request.
pub fn verify_time_sample(
    sample: &Signed<TimeSample>,
    expected_request: &TimeRequest,
    issuer: &VerifyingKey,
) -> Result<(), ContractError> {
    sample.verify(issuer)?;
    if sample.body.request != *expected_request {
        return Err(ContractError::Invalid("time.challenge_binding"));
    }
    Ok(())
}

/// Compute an upper bound using suspend-inclusive caller-supplied measurements.
///
/// `drift_ppm` bounds fractional clock-rate error. This pure function cannot
/// establish that the request was fresh or that the caller measured suspension.
pub fn conservative_time_upper(
    sample: &TimeSample,
    round_trip_ms: U64,
    elapsed_since_receipt_ms: U64,
    drift_ppm: u32,
) -> Result<U64, ContractError> {
    sample.check()?;
    if drift_ppm >= 1_000_000
        || round_trip_ms.get() > MAX_TIME_UNCERTAINTY_MS
        || elapsed_since_receipt_ms.get() > MAX_TIME_SAMPLE_AGE_MS
    {
        return Err(ContractError::Invalid("time.measurement"));
    }
    let elapsed = u128::from(round_trip_ms.get()) + u128::from(elapsed_since_receipt_ms.get());
    let numerator = elapsed * 1_000_000;
    let denominator = u128::from(1_000_000 - drift_ppm);
    let duration_upper = numerator.div_ceil(denominator);
    let upper = u128::from(sample.server_time_ms.get())
        + u128::from(sample.server_error_ms.get())
        + duration_upper;
    u64::try_from(upper)
        .map(U64::from)
        .map_err(|_| ContractError::Invalid("time.overflow"))
}

pub(crate) fn verifying_node_key(key: NodeKey) -> Result<VerifyingKey, ContractError> {
    app_identity_crypto::verifying_key_from_base64(&STANDARD.encode(key.as_bytes()))
        .map_err(|_| ContractError::Signature)
}

fn canonical_hash(entry: &SignedEntry) -> Result<EntryHash, ContractError> {
    mutation_log::entry_hash(entry).map_err(|_| ContractError::Encoding)
}

fn nonzero_challenge(challenge: Hex32) -> Result<(), ContractError> {
    if challenge == Hex32::ZERO {
        return Err(ContractError::Invalid("time.challenge"));
    }
    Ok(())
}

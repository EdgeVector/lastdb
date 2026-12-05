//! Publication transport admission reuses the canonical per-entry grant rules.

use mutation_log::{GrantState, Operation};

use crate::auth::verified_birth_owner;
use crate::{decode_file, ContractError, FileIdentity, Scope, SignedEntry, U64};

/// Version-1 transport policy: member Data order values may lead service time by five minutes.
/// This is an admission cost/clock guard, separate from causal `AcceptEntry`.
pub const MAX_MEMBER_FUTURE_SKEW_MS_V1: u64 = 5 * 60 * 1_000;

/// Require canonical BlobPut permission for B2 preparation, part credentials or finalization.
/// Normal read/submit grants never acquire upload permission from read-evidence access.
pub fn authorize_file_blob_upload(
    scope: &Scope,
    birth: &SignedEntry,
    intent: &crate::storage::UploadIntent,
    verified_grants: &GrantState,
    admission_upper_ms: U64,
) -> Result<(), ContractError> {
    scope.check()?;
    intent.check()?;
    if intent.id.allocation.scope != *scope
        || intent.purpose != crate::storage::UploadPurpose::FileBlob
    {
        return Err(ContractError::Invalid("blob_upload.intent"));
    }
    let owner = verified_birth_owner(scope.database_id, birth)?;
    mutation_log::admit(
        &intent.subject_node_key,
        Some(&owner),
        verified_grants,
        admission_upper_ms.get(),
        Operation::BlobPut,
    )
    .map_err(|_| ContractError::Invalid("blob_upload.admission"))
}

/// Verify exact log bytes and admit every original envelope at the supplied upper time.
///
/// The caller supplies a grant union already verified for this exact scope and
/// birth, for example using `auth::verified_grants`. A bare `GrantState` carries
/// no provenance. The time must come from the service's trusted clock bound,
/// not an author's timestamp or a client-supplied time sample.
///
/// This is metadata admission only. Normal causal `AcceptEntry`, decryption,
/// schema and record checks remain the consuming node's responsibility. The
/// relay's owner-only `DepositSegment` operation is deliberately not used:
/// member direct entries and proposals travel as files under their own grants.
pub fn authorize_file_publication(
    scope: &Scope,
    birth: &SignedEntry,
    file: &FileIdentity,
    exact_bytes: &[u8],
    verified_grants: &GrantState,
    admission_upper_ms: U64,
) -> Result<Vec<SignedEntry>, ContractError> {
    scope.check()?;
    file.check()?;
    if file.stream.database_id != scope.database_id {
        return Err(ContractError::Invalid("publication.file.scope"));
    }
    let owner = verified_birth_owner(scope.database_id, birth)?;
    let entries = decode_file(file, exact_bytes)?;
    for entry in &entries {
        if entry.header().node_key != owner && matches!(entry, SignedEntry::Data { .. }) {
            let ceiling = admission_upper_ms
                .get()
                .checked_add(MAX_MEMBER_FUTURE_SKEW_MS_V1)
                .ok_or(ContractError::Invalid("publication.time_overflow"))?;
            if entry.header().lamport > ceiling {
                return Err(ContractError::Invalid("publication.member_future_time"));
            }
        }
        mutation_log::admit(
            &file.stream.node_key,
            Some(&owner),
            verified_grants,
            admission_upper_ms.get(),
            Operation::Deposit(entry),
        )
        .map_err(|_| ContractError::Invalid("publication.entry.admission"))?;
    }
    Ok(entries)
}

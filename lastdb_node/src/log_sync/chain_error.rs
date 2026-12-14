//! Failures of signed-log grant, relay, and proposal calls.

use lastdb_api::ErrorCode;

use super::CloudState;

pub(crate) const NO_ACCOUNT: &str = "this node has no cloud account";
pub(crate) const UNCONFIRMED: &str = "signed grant was not confirmed";
pub(crate) const FIRST_SNAPSHOT_PENDING: &str =
    "this database must publish its first snapshot before signing authority entries";

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ChainError {
    /// No cloud credentials. Final: the caller does not retry.
    NoAccount,
    /// The signed entry did not reach local AcceptEntry and the signed log.
    Unconfirmed,
    /// The request cannot be a grant or relay call (400).
    Invalid(&'static str),
    /// The database, grantee, or signed entry is not held (404).
    NotFound(&'static str),
    /// The request contradicts the signed chain on this node (409).
    Conflict(&'static str),
    /// This node's key may not author that entry (403).
    Forbidden(&'static str),
    /// The first snapshot is still unpublished. Retryable: authority entries stay unsigned.
    FirstSnapshotPending,
    /// The database waits for a newer LastDB and signs nothing on this device. The text is
    /// the refusal of `database_author::paused_refusal`.
    NeedsUpgrade(String),
}

/// What the app API answers: the contract code (its status and default `Retry-After` come
/// from it), the message, and a longer `Retry-After` when the refusal names one.
pub(crate) struct Reply {
    pub(crate) code: ErrorCode,
    pub(crate) message: std::borrow::Cow<'static, str>,
    pub(crate) retry_after: Option<u64>,
}

impl ChainError {
    pub(crate) fn reply(&self) -> Reply {
        if let Self::NeedsUpgrade(refusal) = self {
            return Reply {
                code: ErrorCode::NeedsUpgrade,
                message: refusal.clone().into(),
                retry_after: None,
            };
        }
        let (code, message, retry_after) = match self {
            Self::NoAccount => (ErrorCode::NoCloudAccount, NO_ACCOUNT, None),
            Self::Unconfirmed => (ErrorCode::ShareConfigurationUnconfirmed, UNCONFIRMED, None),
            Self::Invalid(message) => (ErrorCode::InvalidRequest, *message, None),
            Self::NotFound(message) => (ErrorCode::NotFound, *message, None),
            Self::Conflict(message) => (ErrorCode::Conflict, *message, None),
            Self::Forbidden(message) => (ErrorCode::PermissionDenied, *message, None),
            // The message names the unpublished snapshot; the wait is the share wait.
            Self::FirstSnapshotPending => (
                ErrorCode::Busy,
                FIRST_SNAPSHOT_PENDING,
                Some(lastdb_api::limits::SHARE_RETRY_AFTER_SECS),
            ),
            Self::NeedsUpgrade(_) => (ErrorCode::NeedsUpgrade, "", None),
        };
        Reply {
            code,
            message: message.into(),
            retry_after,
        }
    }
}

/// Gate a call on the node's cloud enrollment for `database_id`.
pub(crate) fn require_enrolled(
    host: &crate::host::Host,
    database_id: &str,
) -> Result<(), ChainError> {
    match super::wait_for_enrollment(host, database_id) {
        CloudState::Enrolled => Ok(()),
        CloudState::NoAccount => Err(ChainError::NoAccount),
    }
}

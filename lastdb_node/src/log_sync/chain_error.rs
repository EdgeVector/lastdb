//! Failures of signed-log grant, relay, and proposal calls.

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
}

/// What the app API answers: status, a code that names the cause when the
/// status alone does not, and the message.
pub(crate) struct Reply {
    pub(crate) status: u16,
    pub(crate) code: Option<&'static str>,
    pub(crate) message: &'static str,
    pub(crate) retry: bool,
    /// Seconds for `Retry-After` when this refusal is retryable.
    pub(crate) retry_after: Option<u64>,
}

impl ChainError {
    pub(crate) const fn reply(&self) -> Reply {
        let (status, code, message, retry, retry_after) = match self {
            Self::NoAccount => (409, Some("no_cloud_account"), NO_ACCOUNT, false, None),
            Self::Unconfirmed => (503, None, UNCONFIRMED, true, None),
            Self::Invalid(message) => (400, None, *message, false, None),
            Self::NotFound(message) => (404, None, *message, false, None),
            Self::Conflict(message) => (409, None, *message, false, None),
            Self::Forbidden(message) => (403, None, *message, false, None),
            Self::FirstSnapshotPending => (
                503,
                Some(lastdb_api::ErrorCode::FirstSnapshotPending.as_str()),
                FIRST_SNAPSHOT_PENDING,
                true,
                Some(lastdb_api::limits::SHARE_RETRY_AFTER_SECS),
            ),
        };
        Reply {
            status,
            code,
            message,
            retry,
            retry_after,
        }
    }
}

const fn same_text(left: &str, right: &str) -> bool {
    let (left, right) = (left.as_bytes(), right.as_bytes());
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// Mapping check for `first_snapshot_pending`. The library sets `test = false`, so the
/// compiler runs this whenever the crate builds. It does not wait: the refusal is immediate.
const fn assert_first_snapshot_pending_reply() {
    let pending = ChainError::FirstSnapshotPending.reply();
    assert!(pending.status == 503);
    assert!(pending.retry);
    let Some(retry_after) = pending.retry_after else {
        panic!("first_snapshot_pending has no retry_after");
    };
    assert!(retry_after == lastdb_api::limits::SHARE_RETRY_AFTER_SECS);
    assert!(same_text(pending.message, FIRST_SNAPSHOT_PENDING));
    let Some(code) = pending.code else {
        panic!("first_snapshot_pending has no code");
    };
    assert!(same_text(
        code,
        lastdb_api::ErrorCode::FirstSnapshotPending.as_str()
    ));
    assert!(matches!(
        lastdb_api::ErrorCode::from_wire(code),
        Some(lastdb_api::ErrorCode::FirstSnapshotPending)
    ));
    let conflict = ChainError::Conflict(FIRST_SNAPSHOT_PENDING).reply();
    assert!(conflict.status == 409);
    assert!(!conflict.retry);
    assert!(conflict.retry_after.is_none());
    assert!(conflict.code.is_none());
}

const _: () = assert_first_snapshot_pending_reply();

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

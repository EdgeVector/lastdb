//! Replies of both sockets: a contract reply type on success, the one `ErrorEnvelope` on every
//! refusal, and the node's internal error (`HostError`) that handlers build before it becomes a
//! contract `Error`.

use fold_db::error::FoldDbError;
use fold_db::fold_db_core::query::fill_wait::FILLING;
use fold_db::schema::SchemaError;
use fold_db::storage::StorageError;
use lastdb_api::error::{
    DetailBirthPending, DetailCasConflict, DetailFieldValueTooLarge, DetailReadLimitHint,
    DetailReadResourceLimit, DetailRetryAfter1, DetailRetryAfter2, DetailSchemaBlocked,
    DetailScopeRecord, DetailStorageFull, DetailUpgrading,
};
use lastdb_api::tags::{ConstFalse, ConstTrue};
use lastdb_api::{
    Error, ErrorCode, ErrorDetail, ErrorDetailBirthPending, ErrorDetailCasConflict,
    ErrorDetailFieldValueTooLarge, ErrorDetailReadResourceLimit, ErrorDetailSchemaBlocked,
    ErrorDetailStorageFull, ErrorDetailUpgrading, ErrorDetailWriteResourceLimit, ErrorEnvelope,
    WriteLimitCode,
};
use serde::Serialize;

use crate::host::owned::OwnedError;
use crate::lastdb_uds::uds_http::UdsResponse;

pub(in crate::exec) use crate::lastdb_uds::uds_http::reason_phrase as status_reason;

/// Seconds a caller waits before it retries a `birth_pending` write.
const BIRTH_PENDING_RETRY_SECS: u64 = lastdb_api::limits::BIRTH_PENDING_RETRY_SECS;
/// Seconds a caller waits before it reads again through a `key_filling` key.
const KEY_FILLING_RETRY_SECS: u64 = lastdb_api::limits::KEY_FILLING_RETRY_SECS;
/// Seconds a caller waits after an unconfirmed share configuration.
pub(in crate::exec) const SHARE_RETRY_AFTER_SECS: u64 = 2;

/// The HTTP status of a refusal. Every code has one status.
#[must_use]
pub(in crate::exec) const fn http_status(code: ErrorCode) -> u16 {
    match code {
        ErrorCode::InvalidRequest
        | ErrorCode::KeyFilling
        | ErrorCode::InvalidShareConfiguration
        | ErrorCode::ReadResourceLimit
        | ErrorCode::UnknownFields => 400,
        ErrorCode::PaymentRequired => 402,
        ErrorCode::PermissionDenied | ErrorCode::NotRecordCreator => 403,
        ErrorCode::NotFound | ErrorCode::SchemaAbsent => 404,
        ErrorCode::Conflict
        | ErrorCode::NoCloudAccount
        | ErrorCode::ExpectedStateMismatch
        | ErrorCode::VersionMismatch
        | ErrorCode::CasConflict => 409,
        ErrorCode::TooLarge | ErrorCode::FieldValueTooLarge => 413,
        ErrorCode::Busy
        | ErrorCode::Upgrading
        | ErrorCode::BirthPending
        | ErrorCode::ShareConfigurationUnconfirmed
        | ErrorCode::SchemaBlocked
        | ErrorCode::WriteResourceLimit
        | ErrorCode::CompactionBehind
        | ErrorCode::UdsWorkerQueueFull => 503,
        ErrorCode::StorageFull => 507,
        ErrorCode::Internal => 500,
    }
}

/// Seconds for the `Retry-After` header of a refusal, by its code.
fn retry_after(error: &Error) -> Option<u64> {
    match error.code {
        ErrorCode::Upgrading => {
            let ms = match error.detail.as_deref() {
                Some(ErrorDetail::Upgrading(detail)) => detail.retry_after_ms,
                _ => crate::prepare_stop::RETRY_AFTER_MS,
            };
            Some(ms.div_ceil(1000))
        }
        ErrorCode::BirthPending => Some(BIRTH_PENDING_RETRY_SECS),
        ErrorCode::KeyFilling => Some(KEY_FILLING_RETRY_SECS),
        ErrorCode::SchemaBlocked | ErrorCode::Busy | ErrorCode::UdsWorkerQueueFull => Some(1),
        ErrorCode::WriteResourceLimit | ErrorCode::CompactionBehind => Some(2),
        ErrorCode::ShareConfigurationUnconfirmed => Some(SHARE_RETRY_AFTER_SECS),
        _ => None,
    }
}

/// A reply with a status and no body.
pub(in crate::exec) fn content_free(status: u16, reason: &'static str) -> UdsResponse {
    UdsResponse::new(status, reason, reason.as_bytes().to_vec())
}

/// A 200 reply with a JSON body.
pub(in crate::exec) fn json_ok<T: Serialize + ?Sized>(body: &T) -> UdsResponse {
    serde_json::to_vec(body).map_or_else(
        |_| error_reply(Error::new(ErrorCode::Internal, "reply did not encode")),
        |bytes| UdsResponse::new(200, "OK", bytes).with_header("Content-Type", "application/json"),
    )
}

/// The reply of a handler: its contract reply type, or its refusal.
pub(in crate::exec) fn reply<T: Serialize>(result: Result<T, Error>) -> UdsResponse {
    match result {
        Ok(body) => json_ok(&body),
        Err(error) => error_reply(error),
    }
}

/// A refusal at the status of its code.
pub(in crate::exec) fn error_reply(error: Error) -> UdsResponse {
    let status = http_status(error.code);
    error_reply_at(status, error)
}

/// A refusal at `status`. Status 500 hides the cause: the message is `internal error`, and
/// index, reason and detail are omitted.
pub(in crate::exec) fn error_reply_at(status: u16, mut error: Error) -> UdsResponse {
    if status == 507 {
        tracing::warn!(target: "lastdb_node::exec", status, "handler storage full: {}", error.message);
    } else if status >= 500 && status != 503 {
        tracing::error!(target: "lastdb_node::exec", status, "handler error: {}", error.message);
        error.message = "internal error".to_owned();
        error.index = None;
        error.reason = None;
        error.detail = None;
    }
    let retry = retry_after(&error);
    let body = serde_json::to_vec(&ErrorEnvelope::from(error)).unwrap_or_else(|_| {
        br#"{"error":{"code":"internal","message":"internal error"}}"#.to_vec()
    });
    let response = UdsResponse::new(status, status_reason(status), body)
        .with_header("Content-Type", "application/json");
    match retry {
        Some(seconds) => response.with_header(
            lastdb_api::limits::headers::RETRY_AFTER,
            seconds.to_string(),
        ),
        None => response,
    }
}

/// The node's internal error. Handlers build it with an HTTP status; it becomes a contract
/// [`Error`] through [`super::app_api::error_envelope`], the one conversion both sockets use.
#[derive(Debug, Clone)]
pub(in crate::exec) struct HostError {
    pub(in crate::exec) status: u16,
    pub(in crate::exec) message: String,
    /// Set when an app API refusal concerns one mutation in the list.
    pub(in crate::exec) index: Option<usize>,
    /// Why a write condition did not hold, as its wire name.
    pub(in crate::exec) reason: Option<&'static str>,
    /// The wire code when the status alone does not name the refusal.
    pub(in crate::exec) code: Option<&'static str>,
    /// Seconds for the `Retry-After` header of the app API reply.
    pub(in crate::exec) retry_after: Option<u64>,
    /// The typed detail of the refusal. Boxed so the error stays small in a `Result`.
    pub(in crate::exec) detail: Option<Box<ErrorDetail>>,
}

impl HostError {
    pub(in crate::exec) fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            index: None,
            reason: None,
            code: None,
            retry_after: None,
            detail: None,
        }
    }

    /// The refusal of a write while a prepare-stop hold is set.
    pub(in crate::exec) fn upgrading() -> Self {
        Self::new(503, "the node is upgrading; retry")
            .with_code(ErrorCode::Upgrading.as_str())
            .with_retry_after(crate::prepare_stop::RETRY_AFTER_MS.div_ceil(1000))
            .with_detail(ErrorDetail::Upgrading(ErrorDetailUpgrading {
                error: DetailUpgrading,
                retry_after_ms: crate::prepare_stop::RETRY_AFTER_MS,
            }))
    }

    /// The refusal of a write to a shared database this device joined by id
    /// before its birth arrived from the relay. The sync loop pulls the birth;
    /// the same write succeeds after it.
    pub(in crate::exec) fn birth_pending() -> Self {
        let message = "this database has no signed birth on this node yet; retry after sync";
        Self::new(503, message)
            .with_code(ErrorCode::BirthPending.as_str())
            .with_retry_after(BIRTH_PENDING_RETRY_SECS)
            .with_detail(ErrorDetail::BirthPending(ErrorDetailBirthPending {
                error: DetailBirthPending,
                message: message.to_owned(),
                retry_after_ms: BIRTH_PENDING_RETRY_SECS * 1000,
            }))
    }

    /// The refusal of a read through an alternate key that is still being
    /// filled once the node's wait is over. The same read answers when the fill ends.
    pub(in crate::exec) fn key_filling() -> Self {
        Self::new(400, FILLING)
            .with_code(ErrorCode::KeyFilling.as_str())
            .with_retry_after(KEY_FILLING_RETRY_SECS)
    }

    /// The refusal for a schema name that no schema on this node has.
    pub(in crate::exec) fn schema_absent(message: impl Into<String>) -> Self {
        Self::new(404, message).with_code(ErrorCode::SchemaAbsent.as_str())
    }

    pub(in crate::exec) fn internal(message: impl Into<String>) -> Self {
        Self::new(500, message)
    }

    /// The mutation this refusal concerns.
    pub(in crate::exec) fn at(mut self, index: usize) -> Self {
        self.index = Some(index);
        self
    }

    /// Why a write condition did not hold, as its wire name.
    pub(in crate::exec) fn with_reason(mut self, reason: &'static str) -> Self {
        self.reason = Some(reason);
        self
    }

    /// Name the refusal by its wire code when the status maps to more than one cause.
    pub(in crate::exec) fn with_code(mut self, code: &'static str) -> Self {
        self.code = Some(code);
        self
    }

    /// Ask the caller to retry after `seconds`.
    pub(in crate::exec) fn with_retry_after(mut self, seconds: u64) -> Self {
        self.retry_after = Some(seconds);
        self
    }

    /// The typed detail of the refusal.
    pub(in crate::exec) fn with_detail(mut self, detail: ErrorDetail) -> Self {
        self.detail = Some(Box::new(detail));
        self
    }
}

impl From<HostError> for Error {
    fn from(error: HostError) -> Self {
        if lastdb_api::normalize_status(error.status) == 500 {
            tracing::error!(target: "lastdb_node::exec", status = error.status, "handler error: {}", error.message);
        }
        super::app_api::error_envelope(&error).error
    }
}

/// A store report as its contract type. The store's report types serialize in the contract's
/// shape; a report that does not read as the contract type is an internal error.
pub(in crate::exec) fn contract<T: serde::de::DeserializeOwned>(
    report: &impl Serialize,
) -> Result<T, HostError> {
    serde_json::to_vec(report)
        .and_then(|bytes| serde_json::from_slice(&bytes))
        .map_err(|error| {
            HostError::internal(format!("store report does not match the contract: {error}"))
        })
}

/// A request reached a database whose store is not open on this node. The node opens it
/// again when it starts, so the refusal can be tried again.
impl From<crate::host::databases::Unavailable> for HostError {
    fn from(unavailable: crate::host::databases::Unavailable) -> Self {
        Self::new(503, unavailable.to_string())
    }
}

impl From<OwnedError> for HostError {
    fn from(error: OwnedError) -> Self {
        let (status, message) = error.status();
        Self::new(status, message)
    }
}

impl From<FoldDbError> for HostError {
    fn from(err: FoldDbError) -> Self {
        match err {
            FoldDbError::Schema(s) => Self::from(s),
            FoldDbError::Config(m) => Self::new(400, m),
            other => Self::internal(other.to_string()),
        }
    }
}

impl From<SchemaError> for HostError {
    fn from(err: SchemaError) -> Self {
        let message = err.to_string();
        match err {
            SchemaError::NotFound(m) => Self::new(404, m),
            SchemaError::StorageRead { .. } => Self::internal(message),
            SchemaError::Blocked(m) if m == FILLING => Self::key_filling(),
            SchemaError::Blocked(m) => Self::new(503, m.clone())
                .with_code(ErrorCode::SchemaBlocked.as_str())
                .with_retry_after(1)
                .with_detail(ErrorDetail::SchemaBlocked(ErrorDetailSchemaBlocked {
                    error: DetailSchemaBlocked,
                    retryable: ConstTrue,
                    retry_after_secs: DetailRetryAfter1,
                    message: m,
                })),
            SchemaError::InvalidCursor(m) => Self::new(400, m),
            SchemaError::CasConflict {
                schema,
                key,
                expected,
                actual,
            } => Self::new(409, message.clone())
                .with_code(ErrorCode::CasConflict.as_str())
                .with_detail(ErrorDetail::CasConflict(ErrorDetailCasConflict {
                    ok: ConstFalse,
                    error: DetailCasConflict,
                    schema,
                    key,
                    expected,
                    actual,
                    message,
                })),
            SchemaError::RecordTooLarge { size, limit } => Self::new(413, message.clone())
                .with_code(ErrorCode::FieldValueTooLarge.as_str())
                .with_detail(ErrorDetail::FieldValueTooLarge(
                    ErrorDetailFieldValueTooLarge {
                        ok: ConstFalse,
                        error: DetailFieldValueTooLarge,
                        scope: DetailScopeRecord,
                        size: size as u64,
                        limit: limit as u64,
                        hint: fold_db::record_value::RECORD_TOO_LARGE_HINT.to_owned(),
                        message,
                    },
                )),
            SchemaError::ReadResourceLimit { detail } => Self::new(400, detail.clone())
                .with_code(ErrorCode::ReadResourceLimit.as_str())
                .with_detail(ErrorDetail::ReadResourceLimit(
                    ErrorDetailReadResourceLimit {
                        error: DetailReadResourceLimit,
                        retryable: ConstFalse,
                        message: detail,
                        hint: DetailReadLimitHint,
                    },
                )),
            SchemaError::WriteResourceLimit { detail } => {
                let (code, kind) = if detail.starts_with("compaction_behind:") {
                    (ErrorCode::CompactionBehind, WriteLimitCode::CompactionBehind)
                } else {
                    (
                        ErrorCode::WriteResourceLimit,
                        WriteLimitCode::WriteResourceLimit,
                    )
                };
                Self::new(503, detail.clone())
                    .with_code(code.as_str())
                    .with_retry_after(2)
                    .with_detail(
                    ErrorDetail::WriteResourceLimit(ErrorDetailWriteResourceLimit {
                        error: kind,
                        retryable: ConstTrue,
                        retry_after_secs: DetailRetryAfter2,
                        message: detail,
                    }),
                )
            }
            SchemaError::StorageFull { detail } => Self::new(507, message.clone())
                .with_code(ErrorCode::StorageFull.as_str())
                .with_detail(ErrorDetail::StorageFull(ErrorDetailStorageFull {
                    ok: ConstFalse,
                    error: DetailStorageFull,
                    detail,
                    retryable: ConstTrue,
                    hint: "the host filesystem is out of space; free disk space, then retry the same write".to_owned(),
                    message,
                })),
            _ => Self::new(400, message),
        }
    }
}

impl From<StorageError> for HostError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::ReadResourceLimit { detail } => {
                Self::from(SchemaError::ReadResourceLimit { detail })
            }
            StorageError::WriteResourceLimit { detail } => {
                Self::from(SchemaError::WriteResourceLimit { detail })
            }
            e => Self::internal(e.to_string()),
        }
    }
}

/// A host error whose 500 message names the operation that failed.
pub(in crate::exec) fn map_host_err(op: &str, err: FoldDbError) -> HostError {
    let mut m = HostError::from(err);
    if m.status == 500 {
        m.message = format!("{op}: {}", m.message);
    }
    m
}

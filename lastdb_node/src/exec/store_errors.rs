//! How the errors of the store and the host become a [`HostError`]: each store refusal keeps
//! its status, its wire code and its typed detail.

use fold_db::error::FoldDbError;
use fold_db::fold_db_core::query::fill_wait::FILLING;
use fold_db::schema::SchemaError;
use fold_db::storage::StorageError;
use lastdb_api::error::{
    DetailCasConflict, DetailFieldValueTooLarge, DetailReadLimitHint, DetailReadResourceLimit,
    DetailRetryAfter1, DetailRetryAfter2, DetailSchemaBlocked, DetailScopeRecord,
    DetailStorageFull,
};
use lastdb_api::tags::{ConstFalse, ConstTrue};
use lastdb_api::{
    ErrorCode, ErrorDetail, ErrorDetailCasConflict, ErrorDetailFieldValueTooLarge,
    ErrorDetailReadResourceLimit, ErrorDetailSchemaBlocked, ErrorDetailStorageFull,
    ErrorDetailWriteResourceLimit, WriteLimitCode,
};

use super::reply::HostError;
use crate::host::owned::OwnedError;

/// A request reached a database whose store is not open on this node. The node opens it
/// again when it starts, so the refusal can be tried again.
impl From<crate::host::databases::Unavailable> for HostError {
    fn from(unavailable: crate::host::databases::Unavailable) -> Self {
        Self::new(ErrorCode::Busy, unavailable.to_string())
    }
}

impl From<OwnedError> for HostError {
    fn from(error: OwnedError) -> Self {
        let (code, message) = error.code();
        Self::new(code, message)
    }
}

impl From<FoldDbError> for HostError {
    fn from(err: FoldDbError) -> Self {
        match err {
            FoldDbError::Schema(s) => Self::from(s),
            FoldDbError::Config(m) => Self::new(ErrorCode::InvalidRequest, m),
            other => Self::internal(other.to_string()),
        }
    }
}

impl From<SchemaError> for HostError {
    fn from(err: SchemaError) -> Self {
        let message = err.to_string();
        match err {
            SchemaError::NotFound(m) => Self::new(ErrorCode::NotFound, m),
            SchemaError::StorageRead { .. } => Self::internal(message),
            SchemaError::Blocked(m) if m == FILLING => Self::key_filling(),
            SchemaError::Blocked(m) => Self::new(ErrorCode::SchemaBlocked, m.clone())
                .with_detail(ErrorDetail::SchemaBlocked(ErrorDetailSchemaBlocked {
                    error: DetailSchemaBlocked,
                    retryable: ConstTrue,
                    retry_after_secs: DetailRetryAfter1,
                    message: m,
                })),
            SchemaError::InvalidCursor(m) => Self::new(ErrorCode::InvalidRequest, m),
            SchemaError::CasConflict {
                schema,
                key,
                expected,
                actual,
            } => Self::new(ErrorCode::CasConflict, message.clone())
                .with_detail(ErrorDetail::CasConflict(ErrorDetailCasConflict {
                    ok: ConstFalse,
                    error: DetailCasConflict,
                    schema,
                    key,
                    expected,
                    actual,
                    message,
                })),
            SchemaError::RecordTooLarge { size, limit } => Self::new(ErrorCode::FieldValueTooLarge, message.clone())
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
            SchemaError::ReadResourceLimit { detail } => Self::new(ErrorCode::ReadResourceLimit, detail.clone())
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
                Self::new(code, detail.clone())
                    .with_detail(
                    ErrorDetail::WriteResourceLimit(ErrorDetailWriteResourceLimit {
                        error: kind,
                        retryable: ConstTrue,
                        retry_after_secs: DetailRetryAfter2,
                        message: detail,
                    }),
                )
            }
            SchemaError::StorageFull { detail } => Self::new(ErrorCode::StorageFull, message.clone())
                .with_detail(ErrorDetail::StorageFull(ErrorDetailStorageFull {
                    ok: ConstFalse,
                    error: DetailStorageFull,
                    detail,
                    retryable: ConstTrue,
                    hint: "the host filesystem is out of space; free disk space, then retry the same write".to_owned(),
                    message,
                })),
            _ => Self::new(ErrorCode::InvalidRequest, message),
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
    if m.code == ErrorCode::Internal {
        m.message = format!("{op}: {}", m.message);
    }
    m
}

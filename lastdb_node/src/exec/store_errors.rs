//! How the errors of the store and the host become a [`HostError`]: each store refusal keeps
//! its status, its wire code and its typed detail.

use fold_db::error::FoldDbError;
use fold_db::fold_db_core::query::fill_wait::FILLING;
use fold_db::schema::SchemaError;
use fold_db::storage::StorageError;
use lastdb_api::{
    CasConflictDetail, ErrorCode, ErrorDetail, FieldValueTooLargeDetail, Key, StorageFullDetail,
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
            SchemaError::Blocked(m) => Self::new(ErrorCode::SchemaBlocked, m),
            SchemaError::InvalidCursor(m) => Self::new(ErrorCode::InvalidRequest, m),
            SchemaError::CasConflict {
                schema,
                key,
                expected,
                actual,
            } => {
                let detail = CasConflictDetail {
                    schema,
                    key: conflict_key(&key),
                    expected,
                    actual,
                };
                Self::new(ErrorCode::CasConflict, message)
                    .with_detail(ErrorDetail::CasConflict(detail))
            }
            SchemaError::RecordTooLarge { size, limit } => Self::new(
                ErrorCode::FieldValueTooLarge,
                format!("{message}; {}", fold_db::record_value::RECORD_TOO_LARGE_HINT),
            )
            .with_detail(ErrorDetail::FieldValueTooLarge(
                FieldValueTooLargeDetail {
                    size: size as u64,
                    limit: limit as u64,
                },
            )),
            SchemaError::ReadResourceLimit { detail } => Self::new(
                ErrorCode::ReadResourceLimit,
                format!("{detail}; request fewer records or fields"),
            ),
            SchemaError::WriteResourceLimit { detail } => {
                let code = if detail.starts_with("compaction_behind:") {
                    ErrorCode::CompactionBehind
                } else {
                    ErrorCode::WriteResourceLimit
                };
                Self::new(code, detail)
            }
            SchemaError::StorageFull { detail } => Self::new(
                ErrorCode::StorageFull,
                format!("{message}; the host filesystem is out of space: free disk space, then send the same write again"),
            )
            .with_detail(ErrorDetail::StorageFull(StorageFullDetail { cause: detail })),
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

/// The key of a compare-and-set conflict. The store names it as the JSON of its key value
/// (`{"hash": .., "range": ..}`); a key it cannot read keeps the text as the hash.
pub(in crate::exec) fn conflict_key(key: &str) -> Key {
    serde_json::from_str::<fold_db::schema::types::KeyValue>(key).map_or_else(
        |_| Key {
            hash: Some(key.to_owned()),
            range: None,
        },
        |value| Key {
            hash: value.hash,
            range: value.range,
        },
    )
}

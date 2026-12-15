//! The typed detail of a refusal: the extra data of the refusals that have some, told apart
//! by `kind`. [`ErrorDetail`] is the `detail` of [`crate::error::Error`]. The code, the
//! message, `retryable` and `retry_after_ms` live on the error itself and are never repeated
//! here.

use serde::{Deserialize, Serialize};

use crate::types::Key;

/// A compare-and-set conflict (status 409): the record and the revisions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct CasConflictDetail {
    /// The schema of the record.
    pub schema: String,
    /// The key of the record.
    pub key: Key,
    /// The revision the write expected; `<absent>` for a create.
    pub expected: String,
    /// The revision the node found. Omitted when no record holds the key.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub actual: Option<String>,
}

/// A record over the record cap (status 413): its size and the cap, in bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct FieldValueTooLargeDetail {
    /// The size of the record value in bytes.
    pub size: u64,
    /// The record cap in bytes.
    pub limit: u64,
}

/// The host filesystem is full (status 507): what the store saw.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StorageFullDetail {
    /// The cause the store reported.
    pub cause: String,
}

/// A mutation names fields the schema does not have (status 400).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct UnknownFieldsDetail {
    /// The schema of the mutation.
    pub schema: String,
    /// The fields the schema does not have.
    pub unknown_fields: Vec<String>,
    /// The fields the schema has.
    pub available_fields: Vec<String>,
}

/// The extra data of a refusal, tagged by `kind`. A client reads a `kind` it does not know as
/// [`ErrorDetail::Unknown`] and acts on the error's `code` alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
#[serde(tag = "kind", rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum ErrorDetail {
    CasConflict(CasConflictDetail),
    FieldValueTooLarge(FieldValueTooLargeDetail),
    StorageFull(StorageFullDetail),
    UnknownFields(UnknownFieldsDetail),
    /// A detail this build does not know: a newer node sent it. Never sent.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

//! The typed detail of a refusal: one closed object per refusal kind, told apart by its
//! literal `error` field. [`ErrorDetail`] is the `detail` of [`crate::error::Error`].

use serde::{Deserialize, Serialize};

use crate::define_literal_tag;
use crate::tags::{ConstFalse, ConstTrue};

define_literal_tag!(const DetailUpgrading = "upgrading");
define_literal_tag!(const DetailBirthPending = "birth_pending");
define_literal_tag!(const DetailSchemaBlocked = "schema_blocked");
define_literal_tag!(const DetailReadResourceLimit = "read_resource_limit");
define_literal_tag!(const DetailCasConflict = "cas_conflict");
define_literal_tag!(const DetailFieldValueTooLarge = "field_value_too_large");
define_literal_tag!(const DetailStorageFull = "storage_full");
define_literal_tag!(const DetailUnknownFields = "unknown_fields");
define_literal_tag!(const DetailScopeRecord = "record");
define_literal_tag!(const DetailReadLimitHint = "request fewer records or fields");
define_literal_tag!(int DetailRetryAfter1 = 1);
define_literal_tag!(int DetailRetryAfter2 = 2);

/// A write refused while a prepare-stop hold is set (status 503).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailUpgrading {
    pub error: DetailUpgrading,
    pub retry_after_ms: u64,
}

/// A write or schema declaration on a joined database before its birth arrived (status 503).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailBirthPending {
    pub error: DetailBirthPending,
    pub message: String,
    pub retry_after_ms: u64,
}

/// A blocked schema (status 503).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailSchemaBlocked {
    pub error: DetailSchemaBlocked,
    pub retryable: ConstTrue,
    pub retry_after_secs: DetailRetryAfter1,
    pub message: String,
}

/// A read over its resource limit (status 400).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailReadResourceLimit {
    pub error: DetailReadResourceLimit,
    pub retryable: ConstFalse,
    pub message: String,
    pub hint: DetailReadLimitHint,
}

/// The code of a write-side resource refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum WriteLimitCode {
    WriteResourceLimit,
    CompactionBehind,
}

/// A write over its resource limit, or compaction behind (status 503).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailWriteResourceLimit {
    pub error: WriteLimitCode,
    pub retryable: ConstTrue,
    pub retry_after_secs: DetailRetryAfter2,
    pub message: String,
}

/// A compare-and-set conflict (status 409).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailCasConflict {
    pub ok: ConstFalse,
    pub error: DetailCasConflict,
    pub schema: String,
    pub key: String,
    pub expected: String,
    #[cfg_attr(feature = "schema", schemars(with = "crate::types::Nullable<String>"))]
    pub actual: Option<String>,
    pub message: String,
}

/// A record over the record cap (status 413).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailFieldValueTooLarge {
    pub ok: ConstFalse,
    pub error: DetailFieldValueTooLarge,
    pub scope: DetailScopeRecord,
    pub size: u64,
    pub limit: u64,
    pub hint: String,
    pub message: String,
}

/// The host filesystem is full (status 507).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailStorageFull {
    pub ok: ConstFalse,
    pub error: DetailStorageFull,
    pub detail: String,
    pub retryable: ConstTrue,
    pub hint: String,
    pub message: String,
}

/// A mutation names fields the schema does not have (status 400).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailUnknownFields {
    pub ok: ConstFalse,
    pub error: DetailUnknownFields,
    pub message: String,
    pub schema_name: String,
    pub unknown_fields: Vec<String>,
    pub available_fields: Vec<String>,
}

/// The code of a share configuration refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum ShareConfigurationCode {
    NoCloudAccount,
    ShareConfigurationUnconfirmed,
}

/// A share link call: no cloud account (409) or unconfirmed configuration (503).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailShareConfiguration {
    pub ok: ConstFalse,
    pub error: ShareConfigurationCode,
    pub message: String,
}

/// The code of a proposal refused by the member's own record rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum RuleRefusalCode {
    NotRecordCreator,
    ExpectedStateMismatch,
}

/// A proposal the member's own record rule refused (403 or 409).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorDetailRuleRefusal {
    pub error: RuleRefusalCode,
    pub message: String,
}

/// The structured detail the node builds for a refusal. Each variant is a closed object;
/// its literal `error` field tells them apart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum ErrorDetail {
    Upgrading(ErrorDetailUpgrading),
    BirthPending(ErrorDetailBirthPending),
    SchemaBlocked(ErrorDetailSchemaBlocked),
    ReadResourceLimit(ErrorDetailReadResourceLimit),
    WriteResourceLimit(ErrorDetailWriteResourceLimit),
    CasConflict(ErrorDetailCasConflict),
    FieldValueTooLarge(ErrorDetailFieldValueTooLarge),
    StorageFull(ErrorDetailStorageFull),
    UnknownFields(ErrorDetailUnknownFields),
    ShareConfiguration(ErrorDetailShareConfiguration),
    RuleRefusal(ErrorDetailRuleRefusal),
}

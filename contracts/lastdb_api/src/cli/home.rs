//! `lastdb home copy` / `verify` JSON report (`--report` and the stdout summary).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
use crate::types::Nullable;

/// Full report of one `lastdb home copy` or `verify` run.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct HomeCopyReportJson {
    pub source_api: u32,
    pub target_api: u32,
    pub databases: Vec<String>,
    pub joined_databases: Vec<HomeCopyJoinedDatabaseJson>,
    pub database_ids: BTreeMap<String, HomeCopyDatabaseIdsJson>,
    pub schemas: BTreeMap<String, HomeCopySchemaCountsJson>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "schema",
        schemars(with = "Nullable<Vec<HomeCopyErasedDatabaseJson>>")
    )]
    pub erased_old_databases: Option<Vec<HomeCopyErasedDatabaseJson>>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "schema",
        schemars(with = "Nullable<Vec<HomeCopyKeptDatabaseJson>>")
    )]
    pub kept_old_databases: Option<Vec<HomeCopyKeptDatabaseJson>>,
    pub records_total: u64,
    pub records_copied: u64,
    /// The time the copy took, in milliseconds.
    pub elapsed_ms: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<f64>"))]
    pub records_per_second: Option<f64>,
    pub problems: Vec<String>,
}

/// A joined (received) database that `home copy` does not move.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct HomeCopyJoinedDatabaseJson {
    pub id: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub name: Option<String>,
    pub owner: String,
    pub rejoin: String,
}

/// Source and target ids of one owned database, with grant members kept on the source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct HomeCopyDatabaseIdsJson {
    pub source: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub target: Option<String>,
    pub members: Vec<String>,
}

/// Record counts for one schema name on the source and target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct HomeCopySchemaCountsJson {
    pub source: usize,
    pub target: usize,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<usize>"))]
    pub copied: Option<usize>,
}

/// An old-backup database this run erased.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct HomeCopyErasedDatabaseJson {
    pub name: String,
    pub id: String,
}

/// An old-backup database this run kept, with the reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct HomeCopyKeptDatabaseJson {
    pub name: String,
    pub id: String,
    pub reason: String,
}

/// Register this module's output types in the owner OpenAPI document.
#[cfg(feature = "schema")]
pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator) {
    let _ = generator.subschema_for::<HomeCopyReportJson>();
}

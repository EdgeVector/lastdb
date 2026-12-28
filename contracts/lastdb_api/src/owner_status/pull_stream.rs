//! Per-stream pull proof rows of `status.cloud_sync.databases.<id>.download`.

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
use crate::types::Nullable;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusPullStream {
    pub stream: String,
    pub relay_seq: u64,
    pub relay_entry_id: String,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub local_seq: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub local_entry_id: Option<String>,
    pub state: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusDownloadSync {
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub applied_through: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub last_error: Option<String>,
    /// Present after a successful pull observation. Absent when no observation is held.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub observation_boundary: Option<String>,
    /// True only after a successful complete equality observation. Absent when none is held.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub caught_up: Option<bool>,
    /// Required pull streams from the last successful observation. Absent when none is held.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<StatusPullStream>"))]
    pub streams: Option<Vec<StatusPullStream>>,
}

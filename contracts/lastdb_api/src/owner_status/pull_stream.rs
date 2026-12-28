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
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub observation_boundary: Option<String>,
    pub caught_up: bool,
    pub streams: Vec<StatusPullStream>,
}

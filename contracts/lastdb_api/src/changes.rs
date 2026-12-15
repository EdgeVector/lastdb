//! Canonical `POST /app/v5/x/changes` request and reply DTOs.

use serde::{Deserialize, Serialize};

use crate::types::{DatabaseName, Key};

/// One changed record key in commit order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ChangeEntry {
    /// Rises by one per changed record, in commit order.
    pub seq: u64,
    pub schema: String,
    pub key: Key,
    pub deleted: bool,
}

/// after defaults to 0, not to the oldest kept entry. The node keeps the newest 250000 entries. The oldest kept number is head - 250000 + 1, and at least 1. gap is true when after is above head, or when after + 1 is below that oldest number. When head is greater than 250000, after 0 is a gap and the reply has no entries. limit defaults to 500 and a larger value is capped at 500. limit 0 returns the head and no entries. An empty schemas list means every schema on the owner socket. On the app socket it means every schema when the app's read grant is *, and only the named schemas otherwise. An app whose read grant names nothing gets permission_denied. A schemas filter still limits the entries. An empty schema name is invalid_request. Set refresh to true to record foreground demand for a relay refresh in the background. The reply still uses the local feed immediately; later polls may reflect new data. Omit it or send false for a passive read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ChangesRequest {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "DatabaseName"))]
    pub database: Option<DatabaseName>,
    /// Return entries numbered above this value. Omit it for 0.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub after: Option<u64>,
    /// Most entries to examine. Omit it for 500. Values above 500 are capped at 500.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "schema",
        schemars(
            with = "usize",
            extend(
                "x-lastdb-default" = crate::limits::CHANGES_PAGE_DEFAULT,
                "x-lastdb-cap" = crate::limits::CHANGES_PAGE_CAP
            )
        )
    )]
    pub limit: Option<usize>,
    /// Schema names to keep. Omit it or send an empty array for the default filter described above.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Vec<String>"))]
    pub schemas: Option<Vec<String>>,
    /// Record foreground demand for a relay refresh in the background. The reply
    /// still uses the local feed immediately; later polls may reflect new data.
    /// Omit it or send false for a passive read.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "bool"))]
    pub refresh: Option<bool>,
}

/// `POST /app/v5/x/changes` reply body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ChangesReply {
    /// sha256 hex of changes:<stream>. It changes when a restore replaces the database.
    pub id: String,
    /// Newest number in the list. Zero means no entry.
    pub head: u64,
    /// Last number this read examined. The reader saves it as after on the next read.
    pub through: u64,
    pub gap: bool,
    pub changes: Vec<ChangeEntry>,
}

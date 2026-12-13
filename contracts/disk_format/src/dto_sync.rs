//! Canonical on-disk DTOs for `<home>/log-sync/<database_id>/*` state files.
//!
//! These types decouple disk persistence from HTTP status responses (`GET /api/status`,
//! `GET /api/backup/snapshot`) and replace ad-hoc `serde_json::json!` error/result files.

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Persisted error file for `<home>/log-sync/<id>/{snapshot-error,reclaim-error}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AsyncOpErrorFile {
    pub request: String,
    pub error: String,
}

/// Persisted result file for `<home>/log-sync/<id>/{snapshot-result,reclaim-result}`: the
/// request nonce and the report of the snapshot or the sweep it asked for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AsyncOpResultFile {
    Snapshot {
        request: String,
        report: SnapshotReportFile,
    },
    Reclaim {
        request: String,
        report: Box<ReclaimLastFile>,
    },
}

impl AsyncOpResultFile {
    /// The nonce of the request this file answers.
    #[must_use]
    pub fn request(&self) -> &str {
        match self {
            Self::Snapshot { request, .. } | Self::Reclaim { request, .. } => request,
        }
    }
}

/// Snapshot completion report stored in `snapshot-last.json` and `snapshot-result`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotReportFile {
    pub snapshot_seq: u64,
    pub files: usize,
    pub snapshot_bytes: u64,
    pub uploaded_files: usize,
    pub uploaded_bytes: u64,
    pub streams: usize,
    pub capture_ms: u64,
    pub upload_ms: u64,
}

/// Persisted state tag in `<home>/log-sync/<id>/snapshot-known.json`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SnapshotKnownState {
    #[default]
    None,
    InProgress,
    Published,
    Installed,
    Blocked,
}

/// Persisted snapshot status in `<home>/log-sync/<id>/snapshot-known.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotKnownFile {
    pub state: SnapshotKnownState,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub taken_at_ms: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub files: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub bytes: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub relay: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub manifest_sha256: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub through_seq: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub snapshot_seq: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub streams: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub message: Option<String>,
}

/// Persisted sweep result in `<home>/log-sync/<id>/reclaim-last.json` and `reclaim-result`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReclaimLastFile {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub swept_at_ms: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub snapshot_seq: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub snapshot_files: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub snapshot_bytes: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub snapshot_blobs: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub snapshot_blob_bytes: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub manifest_bytes: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub named_files: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub named_bytes: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub missing_files: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub entries: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub entry_bytes: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub cloud_files: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub cloud_bytes: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub dropped_files: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub released_bytes: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub message: Option<String>,
}

/// Persisted pending sweep marker in `<home>/log-sync/<id>/reclaim-due.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReclaimDueFile {
    pub snapshot_seq: u64,
    pub relay: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub held: Option<String>,
}

/// Persisted in-flight drop tracker in `<home>/log-sync/<id>/reclaim-named.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReclaimNamedFile {
    pub named: BTreeMap<String, u64>,
    pub files: u64,
    pub bytes: u64,
}

/// Cumulative usage totals: the `usage` member of `<home>/log-sync/<id>/cloud-usage.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CloudUsageCountsFile {
    pub entries: u64,
    pub entry_bytes: u64,
    pub blobs: u64,
    pub blob_bytes: u64,
    pub released_entries: u64,
    pub released_bytes: u64,
    pub released_blobs: u64,
    pub released_blob_bytes: u64,
    pub unconfirmed_blobs: u64,
    pub unconfirmed_blob_bytes: u64,
    pub since_ms: u64,
    pub complete: bool,
}

/// Full persisted ledger in `<home>/log-sync/<id>/cloud-usage.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CloudUsageFile {
    pub usage: CloudUsageCountsFile,
    pub streams: BTreeMap<String, u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub started_after: Option<u64>,
    pub complete_decided: bool,
    pub pending: BTreeMap<String, u64>,
}

/// Persisted birth proof material in `<home>/log-sync/<id>/birth.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BirthMaterialFile {
    pub db_salt: String,
    pub birth_signature: String,
    pub authored_at_ms: u64,
}
/// One stream frontier entry inside [`SnapshotLastFile`] and [`SnapshotBaseFile`].
/// Mirrors `mutation_log::SnapshotThrough`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotThroughFile {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub writer_key: Option<String>,
    pub device_id: String,
    pub writer_seq: u64,
    pub entry_hash: String,
    pub order: u64,
}

/// One file digest row inside [`SnapshotManifestFile`].
/// Mirrors `relay_protocol::SnapshotFileEntry`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotFileEntryFile {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
}

/// Snapshot manifest object embedded in `<home>/log-sync/<id>/snapshot-last.json`.
/// Mirrors `relay_protocol::SnapshotManifest` (`version` omitted on v1 manifests, `upload_id` required).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotManifestFile {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u32"))]
    pub version: Option<u32>,
    pub upload_id: String,
    pub files: Vec<SnapshotFileEntryFile>,
}

/// Persisted last-published snapshot metadata in `<home>/log-sync/<id>/snapshot-last.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotLastFile {
    pub own_seq: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub relay: Option<String>,
    pub through: Vec<SnapshotThroughFile>,
    pub manifest: SnapshotManifestFile,
    pub report: SnapshotReportFile,
}

/// Snapshot metadata embedded in [`CatchUpMarkFile::Replacing`] while restoring a store.
/// Mirrors `lastdb_node::log_sync::personal::snapshot_restore::SnapshotBase`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotBaseFile {
    pub snapshot_seq: u64,
    pub files: usize,
    pub bytes: u64,
    pub download_ms: u64,
    pub publisher: String,
    pub birth_hash: String,
    pub through: Vec<SnapshotThroughFile>,
    pub taken_at_ms: u64,
    pub manifest_sha256: String,
    pub relay: String,
}

/// One entry of the device stream signed by this store (`accepted::author::LocalEntry`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LocalEntryFile {
    pub seq: u64,
    pub hash: String,
    pub order: u64,
}

/// One unsent own-stream entry kept under `<home>/log-sync/<id>/restore-own/`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CatchUpUnsentEntryFile {
    pub sequence: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "(String, u64)"))]
    pub file: Option<(String, u64)>,
}

/// Retained own-stream state carried inside [`CatchUpMarkFile::Replacing`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CatchUpOwnStreamFile {
    pub head: LocalEntryFile,
    pub sent: u64,
    pub unsent: Vec<CatchUpUnsentEntryFile>,
    pub mine: Vec<(String, Vec<u8>)>,
}

/// Persisted catch-up recovery mark in `<home>/log-sync/<id>/restore-pending`.
/// Mirrors `lastdb_node::log_sync::personal::catch_up::mark::Mark`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum CatchUpMarkFile {
    Behind {
        #[serde(default, deserialize_with = "crate::some")]
        #[serde(skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        cause: Option<String>,
        at_ms: u64,
    },
    Replacing {
        #[serde(default, deserialize_with = "crate::some")]
        #[serde(skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "schema", schemars(with = "CatchUpOwnStreamFile"))]
        own: Option<CatchUpOwnStreamFile>,
        #[serde(default, deserialize_with = "crate::some")]
        #[serde(skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "schema", schemars(with = "Box<SnapshotBaseFile>"))]
        base: Option<Box<SnapshotBaseFile>>,
        /// Verified birth entry learned during first-snapshot join, retained until stored in the DB.
        #[serde(default, deserialize_with = "crate::some")]
        #[serde(skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "schema", schemars(with = "serde_json::Value"))]
        birth: Option<serde_json::Value>,
    },
    Applying {
        through: u64,
    },
}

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
pub struct AsyncOpErrorFile {
    pub request: String,
    pub error: String,
}

/// Persisted result file for `<home>/log-sync/<id>/{snapshot-result,reclaim-result}`.
/// Flattens `report` alongside `request` so existing JSON layout stays identical.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct AsyncOpResultFile<T> {
    pub request: String,
    #[serde(flatten)]
    pub report: T,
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

/// Persisted result file at `<home>/log-sync/<id>/snapshot-result`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct SnapshotResultFile {
    pub request: String,
    #[serde(flatten)]
    pub report: SnapshotReportFile,
}

/// Persisted result file at `<home>/log-sync/<id>/reclaim-result`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ReclaimResultFile {
    pub request: String,
    #[serde(flatten)]
    pub report: ReclaimLastFile,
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
pub struct SnapshotKnownFile {
    pub state: SnapshotKnownState,
    pub taken_at_ms: Option<u64>,
    pub files: Option<u64>,
    pub bytes: Option<u64>,
    pub relay: Option<String>,
    pub manifest_sha256: Option<String>,
    pub through_seq: Option<u64>,
    pub snapshot_seq: Option<u64>,
    pub streams: Option<u64>,
    pub message: Option<String>,
}

/// Persisted sweep result in `<home>/log-sync/<id>/reclaim-last.json` and `reclaim-result`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ReclaimLastFile {
    pub swept_at_ms: Option<u64>,
    pub snapshot_seq: Option<u64>,
    pub snapshot_files: Option<u64>,
    pub snapshot_bytes: Option<u64>,
    pub snapshot_blobs: Option<u64>,
    pub snapshot_blob_bytes: Option<u64>,
    pub manifest_bytes: Option<u64>,
    pub named_files: Option<u64>,
    pub named_bytes: Option<u64>,
    pub missing_files: Option<u64>,
    pub entries: Option<u64>,
    pub entry_bytes: Option<u64>,
    pub cloud_files: Option<u64>,
    pub cloud_bytes: Option<u64>,
    pub dropped_files: Option<u64>,
    pub released_bytes: Option<u64>,
    #[serde(default)]
    pub message: Option<String>,
}

/// Persisted pending sweep marker in `<home>/log-sync/<id>/reclaim-due.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct ReclaimDueFile {
    pub snapshot_seq: u64,
    pub relay: String,
    #[serde(default)]
    pub held: Option<String>,
}

/// Persisted in-flight drop tracker in `<home>/log-sync/<id>/reclaim-named.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReclaimNamedFile {
    pub named: BTreeMap<String, u64>,
    #[serde(default)]
    pub files: u64,
    #[serde(default)]
    pub bytes: u64,
}

/// Cumulative usage totals embedded in `<home>/log-sync/<id>/cloud-usage.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct CloudUsageCountsFile {
    pub entries: u64,
    pub entry_bytes: u64,
    pub blobs: u64,
    pub blob_bytes: u64,
    pub released_entries: u64,
    pub released_bytes: u64,
    #[serde(default)]
    pub released_blobs: u64,
    #[serde(default)]
    pub released_blob_bytes: u64,
    pub unconfirmed_blobs: u64,
    pub unconfirmed_blob_bytes: u64,
    pub since_ms: u64,
    pub complete: bool,
}

/// Full persisted ledger in `<home>/log-sync/<id>/cloud-usage.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct CloudUsageFile {
    #[serde(flatten)]
    pub usage: CloudUsageCountsFile,
    #[serde(default)]
    pub streams: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_after: Option<u64>,
    #[serde(default)]
    pub complete_decided: bool,
    #[serde(default)]
    pub pending: BTreeMap<String, u64>,
}

/// Persisted birth proof material in `<home>/log-sync/<id>/birth.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct BirthMaterialFile {
    pub db_salt: String,
    pub birth_signature: String,
    pub authored_at_ms: u64,
}

/// One stream frontier entry inside [`SnapshotLastFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotThroughFile {
    pub writer_key: String,
    pub device_id: String,
    pub writer_seq: u64,
}

/// One file digest row inside [`SnapshotManifestFile`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotFileEntryFile {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
}

/// Snapshot manifest object embedded in `<home>/log-sync/<id>/snapshot-last.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotManifestFile {
    pub version: u32,
    pub files: Vec<SnapshotFileEntryFile>,
}

/// Persisted last-published snapshot metadata in `<home>/log-sync/<id>/snapshot-last.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotLastFile {
    pub own_seq: u64,
    #[serde(default)]
    pub relay: Option<String>,
    pub through: Vec<SnapshotThroughFile>,
    pub manifest: SnapshotManifestFile,
    pub report: SnapshotReportFile,
}

/// Persisted snapshot base checkpoint in `<home>/log-sync/<id>/snapshot-base.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotBaseFile {
    pub snapshot_seq: u64,
    pub through: Vec<SnapshotThroughFile>,
}

/// Persisted catch-up progress marker in `<home>/log-sync/<id>/catch-up.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct CatchUpMarkFile {
    pub recorded_at_ms: u64,
    pub own_acked: u64,
    pub own_unsent: u64,
    #[serde(default)]
    pub relay_streams: BTreeMap<String, u64>,
}

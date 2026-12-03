//! Canonical on-disk DTOs for home operational files, authenticated checkpoints,
//! local-file reference catalog, upgrade history, and ops history samples.

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Clean-shutdown durability receipt written at `<home>/.shutdown_flush_ready`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShutdownFlushReceipt {
    pub version: u32,
    pub pid: u32,
    pub start_ts: u64,
    pub flush_ok: bool,
}

/// One JSONL record in `<home>/upgrade/history.jsonl`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct UpgradeHistoryEntry {
    pub started_at: String,
    pub finished_at: String,
    pub from: String,
    pub to: String,
    pub trigger: String,
    pub result: String,
    pub step: String,
    pub detail: String,
}

/// One per-call delta row in `<home>/ops-history/ops-<ts>.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsCallSampleRow {
    pub caller: String,
    #[serde(default)]
    pub client: Option<String>,
    pub call: String,
    #[serde(default)]
    pub count: u64,
    #[serde(default)]
    pub total_ns: u64,
    #[serde(default)]
    pub slowest_ns: u64,
    #[serde(default)]
    pub items: u64,
    #[serde(default)]
    pub refused: BTreeMap<String, u64>,
}

/// One per-schema delta row in `<home>/ops-history/ops-<ts>.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsSchemaSampleRow {
    pub caller: String,
    #[serde(default)]
    pub client: Option<String>,
    pub schema: String,
    pub op: String,
    #[serde(default)]
    pub items: u64,
    #[serde(default)]
    pub total_ns: u64,
}

/// One write-phase timing entry in [`OpsWritePhasesSample`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsPhaseSample {
    pub phase: String,
    #[serde(default)]
    pub total_ns: u64,
    #[serde(default)]
    pub slowest_ns: u64,
}

/// Write-phase delta timings in `<home>/ops-history/ops-<ts>.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsWritePhasesSample {
    #[serde(default)]
    pub writes: u64,
    #[serde(default)]
    pub phases: Vec<OpsPhaseSample>,
}

/// Commit-log delta stats in `<home>/ops-history/ops-<ts>.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsCommitLogSample {
    #[serde(default)]
    pub flushes: u64,
    #[serde(default)]
    pub flush_micros: u64,
    #[serde(default)]
    pub memory_commits: u64,
    #[serde(default)]
    pub memory_bytes: u64,
}

/// Per-database commit-log delta in [`OpsHistorySample`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsDatabaseSample {
    #[serde(default)]
    pub commit_log: Option<OpsCommitLogSample>,
}

/// One JSONL sample line in `<home>/ops-history/ops-<unix_secs>.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsHistorySample {
    pub ts: u64,
    #[serde(default)]
    pub pid: u32,
    #[serde(default)]
    pub start_ts: u64,
    #[serde(default)]
    pub uptime_secs: u64,
    #[serde(default)]
    pub interval_secs: u64,
    #[serde(default)]
    pub build: Option<String>,
    #[serde(default)]
    pub calls: Vec<OpsCallSampleRow>,
    #[serde(default)]
    pub schemas: Vec<OpsSchemaSampleRow>,
    #[serde(default)]
    pub write_phases: Option<OpsWritePhasesSample>,
    #[serde(default)]
    pub commit_log: Option<OpsCommitLogSample>,
    #[serde(default)]
    pub databases: BTreeMap<String, OpsDatabaseSample>,
}

/// JSON payload inside authenticated checkpoint `<id>/data/disk-run/CAS_DELETE`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CasDeleteIntentFile {
    pub version: u16,
    pub main_home: String,
    pub cas_home: String,
    pub main_before: u64,
    pub main_after: u64,
    pub cas_before: u64,
    pub cas_after_add: u64,
    pub keys: Vec<String>,
}

/// On-disk phase tag inside `<id>/data/disk-run/NODE_CLEANUP`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum NodeCleanupPhaseFile {
    #[default]
    Idle,
    Pending,
    Running,
    WaitingForReads,
    Retrying,
    RecoveryRequired,
    Complete,
}

/// Frontier and generation boundary inside `<id>/data/disk-run/NODE_CLEANUP`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NodeCleanupBoundaryFile {
    pub main_frontier: u64,
    pub cas_frontier: u64,
    pub main_generation: u64,
    pub cas_generation: u64,
}

/// Per-store counters inside `<id>/data/disk-run/NODE_CLEANUP`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NodeCleanupHomeFile {
    pub tiered_runs: usize,
    pub merging_runs: usize,
    pub held_retired_bytes: u64,
    pub removed_files: u64,
}

/// Authenticated checkpoint JSON inside `<id>/data/disk-run/NODE_CLEANUP`.
/// Decoupled from HTTP `NativeCleanupStatus` responses via explicit conversion.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct NodeCleanupFile {
    pub version: u32,
    pub request_id: Option<String>,
    pub phase: NodeCleanupPhaseFile,
    pub complete: bool,
    pub scope: String,
    pub main_home: String,
    pub cas_home: String,
    pub requested_at: Option<u64>,
    pub target: Option<NodeCleanupBoundaryFile>,
    pub completed_at: Option<u64>,
    pub completed_through: Option<NodeCleanupBoundaryFile>,
    pub merge_steps_since_resume: u64,
    pub main: NodeCleanupHomeFile,
    pub cas: NodeCleanupHomeFile,
    pub last_error: Option<String>,
    pub backup_copies_excluded: bool,
    pub live_cas_orphan_repair_included: bool,
}

/// One file reference row inside encrypted `<id>/data/local-file-refs.enc`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LocalFileRefEntryFile {
    pub path: String,
    pub sha256: String,
    pub size_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_after_frontier: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_after_frontier: Option<u64>,
}

impl LocalFileRefEntryFile {
    #[must_use]
    pub fn is_live_at(&self, frontier: u64) -> bool {
        self.added_after_frontier.is_none_or(|f| frontier > f)
            && self.removed_after_frontier.is_none_or(|f| frontier <= f)
    }
}

/// Plaintext JSON inside AEAD-sealed `<id>/data/local-file-refs.enc`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct LocalFileRefsCatalogFile {
    pub version: u32,
    pub files: BTreeMap<String, LocalFileRefEntryFile>,
}

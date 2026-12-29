//! Canonical on-disk DTOs for home operational files, authenticated checkpoints,
//! local-file reference catalog, upgrade history, and ops history samples.

use std::collections::BTreeMap;

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Clean-shutdown durability receipt written at `<home>/.shutdown_flush_ready`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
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
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub client: Option<String>,
    pub call: String,
    pub count: u64,
    pub total_ns: u64,
    pub slowest_ns: u64,
    pub items: u64,
    pub refused: BTreeMap<String, u64>,
    #[serde(
        default,
        deserialize_with = "crate::some",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "OpsReadPhasesSample"))]
    pub read_phases: Option<OpsReadPhasesSample>,
}

/// Read phase measurements for one interval or its slowest measured read.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsReadTimingSample {
    pub reads: u64,
    pub receive_ns: u64,
    pub execute_ns: u64,
    pub encode_ns: u64,
    pub send_ns: u64,
    pub worker_cpu_ns: u64,
    pub cpu_samples: u64,
    pub response_bytes: u64,
    pub send_errors: u64,
}

/// Read phase delta and one slowest request for this interval.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsReadPhasesSample {
    pub total: OpsReadTimingSample,
    pub slowest: OpsReadTimingSample,
}

/// One per-schema delta row in `<home>/ops-history/ops-<ts>.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsSchemaSampleRow {
    pub caller: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub client: Option<String>,
    pub schema: String,
    pub op: String,
    pub items: u64,
    pub total_ns: u64,
}

/// One write-phase timing entry in [`OpsWritePhasesSample`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsPhaseSample {
    pub phase: String,
    pub total_ns: u64,
    pub slowest_ns: u64,
}

/// Write-phase delta timings in `<home>/ops-history/ops-<ts>.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsWritePhasesSample {
    pub writes: u64,
    pub phases: Vec<OpsPhaseSample>,
}

/// Commit-log delta stats in `<home>/ops-history/ops-<ts>.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsCommitLogSample {
    pub flushes: u64,
    pub flush_micros: u64,
    pub memory_commits: u64,
    pub memory_bytes: u64,
}

/// Per-database commit-log delta in [`OpsHistorySample`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsDatabaseSample {
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "OpsCommitLogSample"))]
    pub commit_log: Option<OpsCommitLogSample>,
}

/// One JSONL sample line in `<home>/ops-history/ops-<unix_secs>.jsonl`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct OpsHistorySample {
    pub ts: u64,
    pub pid: u32,
    pub start_ts: u64,
    pub uptime_secs: u64,
    pub interval_secs: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub build: Option<String>,
    pub calls: Vec<OpsCallSampleRow>,
    pub schemas: Vec<OpsSchemaSampleRow>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "OpsWritePhasesSample"))]
    pub write_phases: Option<OpsWritePhasesSample>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "OpsCommitLogSample"))]
    pub commit_log: Option<OpsCommitLogSample>,
    pub databases: BTreeMap<String, OpsDatabaseSample>,
}

/// JSON payload inside authenticated checkpoint `<id>/data/records/CAS_DELETE`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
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

/// On-disk phase tag inside `<id>/data/records/NODE_CLEANUP`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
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

read_stored_enum!(NodeCleanupPhaseFile, "cleanup phase", {
    "idle" => Idle,
    "pending" => Pending,
    "running" => Running,
    "waiting_for_reads" => WaitingForReads,
    "retrying" => Retrying,
    "recovery_required" => RecoveryRequired,
    "complete" => Complete,
});

/// Head and generation boundary inside `<id>/data/records/NODE_CLEANUP`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct NodeCleanupBoundaryFile {
    pub main_head: u64,
    pub cas_head: u64,
    pub main_generation: u64,
    pub cas_generation: u64,
}

/// Per-store counters inside `<id>/data/records/NODE_CLEANUP`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct NodeCleanupHomeFile {
    pub tiered_runs: usize,
    pub merging_runs: usize,
    pub held_retired_bytes: u64,
    pub removed_files: u64,
}

/// Authenticated checkpoint JSON inside `<id>/data/records/NODE_CLEANUP`.
/// Decoupled from HTTP `NativeCleanupStatus` responses via explicit conversion.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct NodeCleanupFile {
    pub version: u32,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub request_id: Option<String>,
    pub phase: NodeCleanupPhaseFile,
    pub complete: bool,
    pub scope: String,
    pub main_home: String,
    pub cas_home: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub requested_at: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "NodeCleanupBoundaryFile"))]
    pub target: Option<NodeCleanupBoundaryFile>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub completed_at: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "NodeCleanupBoundaryFile"))]
    pub completed_through: Option<NodeCleanupBoundaryFile>,
    pub merge_steps_since_resume: u64,
    pub main: NodeCleanupHomeFile,
    pub cas: NodeCleanupHomeFile,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub last_error: Option<String>,
    pub backup_copies_excluded: bool,
    pub live_cas_orphan_repair_included: bool,
}

/// One file reference row inside encrypted `<id>/data/local-file-refs.enc`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct LocalFileRefEntryFile {
    pub path: String,
    pub blob_id: String,
    pub size_bytes: u64,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub added_after_head: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub removed_after_head: Option<u64>,
}

impl LocalFileRefEntryFile {
    #[must_use]
    pub fn is_live_at(&self, head: u64) -> bool {
        self.added_after_head.is_none_or(|f| head > f)
            && self.removed_after_head.is_none_or(|f| head <= f)
    }
}

/// Plaintext JSON inside AEAD-sealed `<id>/data/local-file-refs.enc`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct LocalFileRefsCatalogFile {
    pub version: u32,
    pub files: BTreeMap<String, LocalFileRefEntryFile>,
}

/// The upgrade policy in `<home>/upgrade/config.toml`.
///
/// The file is text, not JSON: one `key = value` line per member, a text value in double
/// quotes, a number bare, and `#` starts a comment. A key this type does not name is refused.
/// `service_label` has no line until a service is configured; every other member has one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
pub struct UpgradeConfigFile {
    /// `stable` or `nightly`.
    pub channel: String,
    /// `off`, `check` or `apply`.
    pub auto: String,
    /// Local time, `HH:MM-HH:MM`.
    pub window: String,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub service_label: Option<String>,
    pub soak_secs: u64,
    pub stop_timeout_secs: u64,
    pub rss_limit_mb: u64,
}

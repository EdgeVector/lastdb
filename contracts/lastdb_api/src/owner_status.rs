//! Owner Socket API status types: `GET /api/v2/status`, the database rows it shares with
//! prepare-stop, and the cloud sync report.

use crate::define_literal_tag;
#[cfg(feature = "schema")]
use crate::types::Nullable;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Worker pool snapshot of one Unix socket listener (`status.uds` for the owner socket, `status.app_socket` for the app socket).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusUdsPool {
    pub workers: u64,
    pub queue_capacity: u64,
    pub in_flight: u64,
    pub submitted: u64,
    pub queue_full_rejects: u64,
}

/// What the spool of a database holds (`status.spool` for the default database; `spool` of an open row of `databases.all`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusSpool {
    pub head: u64,
    pub acked: u64,
    pub snapshot_required: bool,
    pub gap: bool,
    pub retained_bytes: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub uploaded_seq: Option<u64>,
}

/// Ordered flushes of one store's commit log since it opened, and its memory layer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusCommitLog {
    pub flushes: u64,
    pub mean_flush_micros: u64,
    pub total_flush_micros: u64,
    pub slowest_flush_micros: u64,
    pub memory_commits: u64,
    pub memory_bytes: u64,
}

/// A database whose store is not open on this node (`databases.unavailable[]` and `databases.waiting[]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusUnavailableDatabase {
    pub id: String,
    pub error: String,
}

define_literal_tag!(enum DatabaseStateOpen = "open");

/// A row of `databases.all` (and `databases` of prepare-stop) for an open database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusOpenDatabaseRow {
    pub state: DatabaseStateOpen,
    pub spool_head: u64,
    pub spool_acked: u64,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusSpool>"))]
    pub spool: Option<StatusSpool>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusCommitLog>"))]
    pub commit_log: Option<StatusCommitLog>,
    pub requires_recovery: bool,
    pub default: bool,
    pub id: String,
}

/// The state of a database whose store is not open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum ClosedDatabaseState {
    Waiting,
    Unavailable,
}

/// A row of `databases.all` (and `databases` of prepare-stop) for a database whose store is not open.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusClosedDatabaseRow {
    pub state: ClosedDatabaseState,
    pub default: bool,
    pub id: String,
}

/// One database of the node, default first: an open row or a waiting/unavailable row, told apart by `state`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum StatusDatabaseRow {
    Open(StatusOpenDatabaseRow),
    Closed(StatusClosedDatabaseRow),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum StatusSnapshotState {
    None,
    InProgress,
    Published,
    Installed,
    Blocked,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusSnapshot {
    pub state: StatusSnapshotState,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub taken_at_ms: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub relay: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub manifest_blob_id: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub last_seq: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub seq: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub streams: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusSweep {
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub swept_at_ms: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub seq: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub snapshot_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub snapshot_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub snapshot_blobs: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub snapshot_blob_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub manifest_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub named_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub named_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub missing_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub entries: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub entry_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub cloud_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub cloud_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub dropped_files: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub released_bytes: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusCloudUsage {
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusBlockedUpload {
    pub seq: u64,
    /// The entry's time in milliseconds; null when the node has not read the entry.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub time_ms: Option<u64>,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusUploadSync {
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub spool_head: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub spool_confirmed_through: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub last_error: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusBlockedUpload>"))]
    pub oldest_blocked: Option<StatusBlockedUpload>,
}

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

/// Phase of the catch-up of a database that is behind what the relay kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub enum StatusCatchUpPhase {
    Behind,
    Replacing,
    Applying,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    #[cfg_attr(feature = "schema", schemars(skip))]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusCatchUp {
    pub phase: StatusCatchUpPhase,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub own_through: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub cause: Option<String>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<bool>"))]
    pub relay_reached: Option<bool>,
}

/// An entry of one database that this LastDB keeps and does not understand, under
/// `cloud_sync.databases.<id>.needs_upgrade`. Nothing at or after it on its stream is applied
/// until a LastDB that understands it runs on this home. Local reads go on. With
/// `database_paused` this device refuses every local write to the database (`needs_upgrade`,
/// 409) until then; without it local writes go on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusNeedsUpgrade {
    /// What this LastDB does not know: a label (`log.name`), a seal wrapper byte
    /// (`seal wrapper 0x02`) or a content kind (`content kind name`).
    pub unknown: String,
    /// The stream that holds the entry: `<signer key>:<stream id>`.
    pub stream: String,
    /// The sequence number of the entry on that stream.
    pub seq: u64,
    /// True when the entry is on a stream of the owner: nothing later of any stream of the
    /// database is applied, and this node publishes no snapshot and sends no trim for it.
    /// False when it is on a member's stream: only that stream waits.
    pub database_paused: bool,
    /// How many streams of the database wait at an entry this LastDB does not understand.
    pub streams: u64,
    /// The protocol feature level the entry needs, in decimal (`3`), when it is above the level
    /// this LastDB reads (`versions.this`). Levels are u16 values from the one `FEATURES` table of
    /// the mutation log protocol, not LastDB release versions. Absent when the entry needs no
    /// higher level.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub needs: Option<String>,
}

/// The protocol feature level one stream showed this node, under
/// `cloud_sync.databases.<id>.versions.streams`. Every signed entry carries the level it needs:
/// a u16 from the one `FEATURES` table of the mutation log protocol, not a LastDB release version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusStreamVersions {
    /// The stream: `<signer key>:<stream id>`.
    pub stream: String,
    /// The highest protocol feature level, in decimal, that an entry this node read of the
    /// stream needs.
    pub needs: String,
}

/// The protocol feature levels in one database as this node sees them, under
/// `cloud_sync.databases.<id>.versions`: its own, and what each stream it read showed. Levels are
/// u16 values from the one `FEATURES` table of the mutation log protocol, written in decimal; they
/// are not LastDB release versions. It is a readout only; no level here is a basis for access.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusVersions {
    /// The highest protocol feature level this node reads, in decimal: what it compares the
    /// `needs` of an entry with.
    pub this: String,
    /// One row for each stream of the database that this node read from a relay, by stream.
    pub streams: Vec<StatusStreamVersions>,
}

/// Upload, download, snapshot and cleanup progress of one database, under `cloud_sync.databases.<id>`. `last_turn_error` is present only after a failed turn, `needs_upgrade` only while an entry this LastDB does not understand waits, and `versions` once a turn read the database.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusCloudSyncDatabase {
    pub upload: StatusUploadSync,
    pub download: StatusDownloadSync,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusSnapshot>"))]
    pub snapshot: Option<StatusSnapshot>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusSweep>"))]
    pub cleanup: Option<StatusSweep>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusCloudUsage>"))]
    pub usage: Option<StatusCloudUsage>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<StatusCatchUp>"))]
    pub catch_up: Option<StatusCatchUp>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub last_turn_error: Option<String>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "StatusNeedsUpgrade"))]
    pub needs_upgrade: Option<StatusNeedsUpgrade>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "StatusVersions"))]
    pub versions: Option<StatusVersions>,
}

/// `status.cloud_sync` of `GET /api/v2/status`. `snapshot` and `sweep` are the default (personal) database's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct StatusCloudSync {
    pub connected: bool,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub environment: Option<String>,
    pub captures_accepted: bool,
    pub payment_hold: bool,
    #[serde(default = "crate::absent::sync_enabled")]
    pub sync_enabled: bool,
    #[serde(default)]
    pub payment_failed: bool,
    #[serde(default)]
    pub billing_unavailable: bool,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub billing_after_ms: Option<u64>,
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub free_until_ms: Option<u64>,
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub last_error: Option<String>,
    /// Sync progress by database id.
    pub databases: BTreeMap<String, StatusCloudSyncDatabase>,
    pub snapshot: StatusSnapshot,
    pub sweep: StatusSweep,
}

//! What `lastdb upgrade` reads from a daemon of another build.
//!
//! The upgrader always talks to a daemon that is not its own build: the old one before
//! the stop and the new one after the start. Each build's replies are closed by its own
//! contract, so a reply type of this build refuses a member the other build adds or no
//! longer sends (the 2026-12-11 nightly's `/api/status` sends `features`, which API 56
//! removed). These views name only the members the upgrader reads, and ignore the rest.
//! They are read with `Client::call_as`, on the contract's route with the contract's
//! request. Every other caller reads the contract's own reply types.

use serde::{Deserialize, Serialize};

/// `GET /api/system/boot-identity`.
#[derive(Deserialize)]
pub(in crate::upgrade) struct BootIdentity {
    pub(in crate::upgrade) pid: u32,
    pub(in crate::upgrade) process_start_ts: u64,
    pub(in crate::upgrade) build: String,
}

/// `GET /api/db/native-status`.
#[derive(Deserialize)]
pub(in crate::upgrade) struct NativeStatus {
    pub(in crate::upgrade) native_disk: NativeDisk,
}

#[derive(Deserialize)]
pub(in crate::upgrade) struct NativeDisk {
    pub(in crate::upgrade) writer_failed: bool,
}

/// `GET /api/status`.
#[derive(Deserialize)]
pub(in crate::upgrade) struct StatusReply {
    pub(in crate::upgrade) status: Status,
}

#[derive(Deserialize)]
pub(in crate::upgrade) struct Status {
    pub(in crate::upgrade) cloud_sync: CloudSync,
    #[serde(default)]
    pub(in crate::upgrade) spool: Option<Spool>,
    pub(in crate::upgrade) databases: Databases,
}

#[derive(Deserialize)]
pub(in crate::upgrade) struct CloudSync {
    pub(in crate::upgrade) connected: bool,
    #[serde(default)]
    pub(in crate::upgrade) environment: Option<String>,
    #[serde(default)]
    pub(in crate::upgrade) last_error: Option<String>,
}

#[derive(Deserialize)]
pub(in crate::upgrade) struct Spool {
    pub(in crate::upgrade) head: u64,
    pub(in crate::upgrade) acked: u64,
}

#[derive(Deserialize)]
pub(in crate::upgrade) struct Databases {
    pub(in crate::upgrade) all: Vec<DatabaseRow>,
}

/// One row of `status.databases.all` or of the prepare-stop reply. An open row has
/// `state: "open"` and its spool position; a waiting or unavailable row has neither.
#[derive(Deserialize)]
pub(in crate::upgrade) struct DatabaseRow {
    pub(in crate::upgrade) id: String,
    pub(in crate::upgrade) state: String,
    #[serde(default)]
    pub(in crate::upgrade) spool_head: Option<u64>,
    #[serde(default)]
    pub(in crate::upgrade) spool_acked: Option<u64>,
}

impl DatabaseRow {
    /// The spool head and acked position of an open row.
    pub(in crate::upgrade) fn open_spool(&self) -> Option<(u64, u64)> {
        match (self.state.as_str(), self.spool_head, self.spool_acked) {
            ("open", Some(head), Some(acked)) => Some((head, acked)),
            _ => None,
        }
    }
}

/// `GET /api/system/auto-identity`.
#[derive(Deserialize)]
pub(in crate::upgrade) struct Identity {
    pub(in crate::upgrade) user_hash: String,
}

/// `GET /api/db/schemas`.
#[derive(Deserialize)]
pub(in crate::upgrade) struct SchemasReport {
    pub(in crate::upgrade) schema_storage: SchemaStorage,
}

#[derive(Deserialize)]
pub(in crate::upgrade) struct SchemaStorage {
    pub(in crate::upgrade) per_schema: Vec<SchemaCount>,
}

#[derive(Deserialize)]
pub(in crate::upgrade) struct SchemaCount {
    pub(in crate::upgrade) schema_name: String,
    pub(in crate::upgrade) record_count: u64,
}

/// `POST /v1/read` with one item.
#[derive(Deserialize)]
pub(in crate::upgrade) struct ReadReply {
    pub(in crate::upgrade) results: Vec<ReadResult>,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub(in crate::upgrade) enum ReadResult {
    Records { records: Vec<Record> },
    Keys { keys: Vec<Key> },
    Error { error: serde_json::Value },
}

/// The stored part of a record: what a write changes, not the shape of the reply.
/// It serializes with sorted members: the fields are declared in sorted order and
/// `serde_json` is built without `preserve_order`, so `record` keeps sorted keys too.
#[derive(Deserialize, Serialize)]
pub(in crate::upgrade) struct Record {
    pub(in crate::upgrade) key: Key,
    pub(in crate::upgrade) record: serde_json::Map<String, serde_json::Value>,
    pub(in crate::upgrade) revision: String,
}

#[derive(Deserialize, Serialize)]
pub(in crate::upgrade) struct Key {
    #[serde(default)]
    pub(in crate::upgrade) hash: Option<String>,
    #[serde(default)]
    pub(in crate::upgrade) range: Option<String>,
}

/// `POST /api/system/prepare-stop`.
#[derive(Deserialize)]
pub(in crate::upgrade) struct PrepareStopReply {
    pub(in crate::upgrade) head: u64,
    pub(in crate::upgrade) acked: u64,
    pub(in crate::upgrade) cloud: String,
    pub(in crate::upgrade) detail: String,
    pub(in crate::upgrade) databases: Vec<DatabaseRow>,
}

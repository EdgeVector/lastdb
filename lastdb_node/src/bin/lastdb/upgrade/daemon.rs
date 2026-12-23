//! What `lastdb upgrade` asks of a running daemon: the preflight snapshot, the drain
//! before a stop, and the checks after a start. All calls go over the owner socket.

use std::path::Path;
use std::time::Duration;

use disk_format::dto_upgrade::UpgradeRecordStored;
use lastdb_api::read::{ReadByKey, ReadItem, ReadKeyList, ReadResult};
use lastdb_api::route::{
    DbStorageGetRoute, DbSchemasRoute, StatusRoute, SystemIdentityRoute,
    SystemBootRoute,
};
use lastdb_api::{DatabaseScopeQuery, Key, KeyInput, SchemaName};
use sha2::{Digest as _, Sha256};

use crate::probe_health;
use crate::uds_client::{describe, read_one, Client};

#[path = "daemon_drain.rs"]
mod daemon_drain;

pub(super) use daemon_drain::{cancel_stop, prepare_stop, Drain};

const SOCKET_TIMEOUT: Duration = Duration::from_secs(10);

/// One record of the largest schema, read before the stop and again after the start.
#[derive(Debug, Clone)]
pub(super) struct Sample {
    pub(super) schema: String,
    pub(super) hash: String,
    pub(super) range: Option<String>,
    pub(super) record_hash: String,
}

#[derive(Debug, Clone)]
pub(super) struct Snapshot {
    pub(super) pid: u32,
    pub(super) start_ts: u64,
    pub(super) build: String,
    pub(super) head: u64,
    pub(super) acked: u64,
    /// The node has saved cloud credentials (`cloud_sync.connected`).
    pub(super) cloud_connected: bool,
    pub(super) user_hash: String,
    pub(super) sample: Option<Sample>,
}

fn client(socket: &Path) -> Client {
    Client::at(socket).any_build().timeout(SOCKET_TIMEOUT)
}

pub(super) fn health_ok(socket: &Path) -> bool {
    probe_health(socket).is_ok()
}

/// The pid and start time (Unix seconds, as the flush receipt and the handoff keep it) the
/// daemon reports, and its build.
pub(super) fn boot_identity(socket: &Path) -> Result<(u32, u64, String), String> {
    let reply = client(socket)
        .get::<SystemBootRoute>()
        .map_err(|error| format!("boot identity: {}", describe(&error)))?;
    Ok((reply.pid, reply.process_start_ms / 1000, reply.build))
}

pub(super) fn writer_failed(socket: &Path) -> Result<bool, String> {
    client(socket)
        .call::<DbStorageGetRoute>(&DatabaseScopeQuery::default())
        .map(|reply| reply.native_disk.writer_failed)
        .map_err(|error| format!("native status: {}", describe(&error)))
}

/// The owner user hash of the daemon.
pub(super) fn user_hash(socket: &Path) -> Result<String, String> {
    client(socket)
        .get::<SystemIdentityRoute>()
        .map(|reply| reply.user_hash)
        .map_err(|error| format!("identity: {}", describe(&error)))
}

/// The cloud backup reached the spool positions the old daemon had at the drain.
pub(super) fn acked_reached(
    socket: &Path,
    handoff: &disk_format::dto_upgrade::UpgradeHandoff,
) -> Result<bool, String> {
    let status = client(socket)
        .get::<StatusRoute>()
        .map_err(|error| format!("status: {}", describe(&error)))?
        .status;
    let default_ok = handoff
        .ack_target
        .is_none_or(|target| status.spool.as_ref().map_or(0, |spool| spool.acked) >= target);
    let per_db_ok = handoff.database_ack_targets.iter().all(|target| {
        status.databases.all.iter().any(|row| match row {
            lastdb_api::StatusDatabaseRow::Open(row) => {
                row.id == target.database && row.spool_acked >= target.acked
            }
            lastdb_api::StatusDatabaseRow::Closed(_) => false,
        })
    });
    Ok(default_ok && per_db_ok)
}

struct Spool {
    head: u64,
    acked: u64,
    connected: bool,
}

/// The spool position and the cloud state.
fn spool_and_cloud(socket: &Path) -> Result<Spool, String> {
    let status = client(socket)
        .get::<StatusRoute>()
        .map_err(|error| format!("status: {}", describe(&error)))?
        .status;
    let sync = &status.cloud_sync;
    let connected = sync.sync_enabled && sync.connected;
    let configured = connected || sync.environment.is_some() || sync.last_error.is_some();
    let (head, acked) = match &status.spool {
        Some(spool) => (spool.head, spool.acked),
        // A home that captures nothing for the cloud has no spool and no backlog.
        None if !configured => (0, 0),
        None => return Err("cloud sync is set up, but the status reply has no spool".into()),
    };
    Ok(Spool {
        head,
        acked,
        connected,
    })
}

/// Read one record and hash its stored value: the key, the revision and the fields.
///
/// The hash before the stop comes from the old daemon and the hash after the start from
/// the new one, so it must not cover the shape of the read reply. A release may add a
/// reply member to every record (v48 added `inline_file`), and that is not a change to
/// the record. Only `key`, `revision` and `record` are compared; a write to the record
/// changes its revision. Objects are sorted first, because query records use hash maps
/// and a restart can change their member order without changing the record.
pub(super) fn record_hash(
    socket: &Path,
    schema: &str,
    hash: &str,
    range: Option<&str>,
) -> Result<String, String> {
    let item = ReadItem::ByKey(ReadByKey {
 kind: lastdb_api::ReadKindKey,
        database: None,
        schema: SchemaName(schema.to_owned()),
        key: KeyInput {
            hash: hash.to_owned(),
            range: range.map(str::to_owned),
        },
        via: None,
        limit: None,
        cursor: None,
        keys_only: None,
        file: None,
        file_dir: None,
    });
    let ReadResult::Records(page) = read_one(&client(socket), item)
        .map_err(|error| format!("the sample read failed: {}", describe(&error)))?
    else {
        return Err("the sample read reply has no records".into());
    };
    // Both builds hash `UpgradeRecordStored`, the one definition in `disk_format`.
    let stored: Vec<UpgradeRecordStored> = page
        .records
        .into_iter()
        .map(|r| UpgradeRecordStored {
            hash: r.key.hash,
            range: r.key.range,
            record: r.record.0.into_iter().collect(),
            revision: r.revision,
        })
        .collect();
    let bytes = serde_json::to_vec(&stored).map_err(|e| e.to_string())?;
    Ok(fold_db::hex::hex_lower(Sha256::digest(&bytes)))
}

/// The first key of a `keys_only` listing of the schema with the most records, and
/// the hash of that record. `None` only when the home holds no record; any read error is
/// an error, so the sample check is never dropped silently.
fn pick_sample(socket: &Path) -> Result<Option<Sample>, String> {
    let report = client(socket)
        .call::<DbSchemasRoute>(&DatabaseScopeQuery::default())
        .map_err(|error| format!("schema list: {}", describe(&error)))?;
    let mut largest: Option<(u64, &str)> = None;
    for s in &report.schema_storage.per_schema {
        let (name, count) = (s.schema_name.as_str(), s.record_count);
        let better = largest.is_none_or(|(c, n)| count > c || (count == c && name < n));
        if count > 0 && better {
            largest = Some((count, name));
        }
    }
    let Some((_, schema)) = largest else {
        return Ok(None);
    };
    let schema = schema.to_owned();
    let item = ReadItem::KeyList(ReadKeyList {
 kind: lastdb_api::ReadKindKeyList,
        database: None,
        schema: SchemaName(schema.clone()),
        limit: Some(1),
        cursor: None,
    });
    let ReadResult::Keys(page) = read_one(&client(socket), item)
        .map_err(|error| format!("the key listing failed: {}", describe(&error)))?
    else {
        return Err("the key listing of the largest schema has no keys".into());
    };
    let Key { hash, range } = page.keys.into_iter().next().ok_or(
        "the schema list counts records, but the key listing of the largest schema is empty",
    )?;
    let hash = hash.ok_or("the first key of the largest schema has no hash")?;
    let range = range.filter(|r| !r.is_empty());
    let record_hash = record_hash(socket, &schema, &hash, range.as_deref())?;
    Ok(Some(Sample {
        schema,
        hash,
        range,
        record_hash,
    }))
}

/// Step 3: the running daemon is healthy, is the service's process, and its position
/// is recorded. Any failure here changes nothing.
pub(super) fn preflight(socket: &Path, service_pid: Option<u32>) -> Result<Snapshot, String> {
    if !health_ok(socket) {
        return Err("the daemon does not answer /health".into());
    }
    let (pid, start_ts, build) = boot_identity(socket)?;
    match service_pid {
        Some(expected) if expected == pid => {}
        Some(expected) => {
            return Err(format!(
                "the daemon on the socket is pid {pid}, but the service runs pid {expected}; another process holds this home"
            ));
        }
        None => return Err("the service has no running process".into()),
    }
    if writer_failed(socket)? {
        return Err("the daemon's writer has failed; it needs a human before any upgrade".into());
    }
    let spool = spool_and_cloud(socket)?;
    let user_hash = user_hash(socket)?;
    let sample = pick_sample(socket).map_err(|e| format!("cannot read the sample record: {e}"))?;
    Ok(Snapshot {
        pid,
        start_ts,
        build,
        head: spool.head,
        acked: spool.acked,
        cloud_connected: spool.connected,
        user_hash,
        sample,
    })
}

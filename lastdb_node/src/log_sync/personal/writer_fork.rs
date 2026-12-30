//! A copied or rolled-back home gets a stream of its own.
//!
//! The device id names the one stream this installation writes. Two copies of a home share it,
//! and so do a home and an older state of it that was put back. The first copy to upload a log
//! file of the next number keeps the number. The cloud refuses the other copy's file, because a
//! file is never replaced, and that copy could not send another write. It also did not see the
//! first copy's writes, because a device does not read its own stream.
//!
//! The refused copy changes to a new stream. Its unsent entries are signed again, in order, as
//! the first entries of the new stream, and it then reads the old stream as that of any other
//! device of the owner. Both copies keep all their writes. A record that both changed resolves
//! by the order values of the writes, as between any two devices.
//!
//! 1. A turn meets the conflict ([`request`]). It looks at every database, because the home has
//!    one device id for all of them, writes the state file and asks for a reopen.
//! 2. The next start, before it serves, signs the unsent entries of every database again into
//!    plan files ([`prepare`]), then names the new device id. Up to that moment nothing changed,
//!    and a failure leaves the home on its old stream with the conflict reported.
//! 3. The stores open again under the new id, and each takes its plan ([`apply`]). A stop at any
//!    point goes on at the next start. A database that cannot take its plan stays closed.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use mutation_log::{SignedEntry, StreamId};
use serde::{Deserialize, Serialize};

use crate::host::databases::Database;
use crate::host::Host;
use crate::log_sync::direct_r2::{new_writer, paths};
use crate::profile::private_fs as disk;

mod apply;
mod prepare;

const STATE_LIMIT: usize = 4096;
/// The most a plan file holds. A home with more unsent entries stays on its old stream.
const PLAN_LIMIT: usize = 256 << 20;
/// How long a home whose entries could not be signed again waits before it tries again.
const RETRY_MS: u64 = 24 * 60 * 60 * 1000;

/// What a turn reports when the home changes to a new stream.
pub(in crate::log_sync) const MOVING: &str =
    "Another copy of this home uploads to the same stream. This copy changes to a new stream \
     and sends its unsent writes again.";
/// What a turn reports when it cannot.
pub(in crate::log_sync) const STUCK: &str =
    "Direct Sync writer stream conflict: another copy of this home uploads to the same stream. \
     Unsent writes are kept on this device and are not in the cloud.";

/// The state file. It exists from the conflict until every database changed its stream.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Fork {
    /// The stream that another copy writes.
    from: String,
    /// The stream this home changes to, once the plans are on disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    to: Option<String>,
    /// When the start found that the home cannot change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refused_ms: Option<u64>,
}

/// The key of a signed-log row and its value, `None` for a row that goes.
type Row = (String, Option<Vec<u8>>);

/// What one database takes under the new device id.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    /// The unsent entries, signed again from sequence 1 of the new stream.
    entries: Vec<SignedEntry>,
    /// The old id of each grant among `entries`, in their order.
    grants: Vec<String>,
    /// The signed-log rows that name the entries by their new ids.
    rows: Vec<Row>,
}

fn plan_path(home: &Path, database_id: &str) -> PathBuf {
    paths::writer_fork_plans(home).join(format!("{database_id}.json"))
}

fn load(home: &Path) -> Result<Option<Fork>, String> {
    let failed = "the state of a stream change cannot be read";
    disk::read_limited(&paths::writer_fork(home), STATE_LIMIT)
        .map_err(|_| failed)?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(|_| failed.to_owned()))
        .transpose()
}

fn save(home: &Path, fork: &Fork) -> Result<(), String> {
    let bytes = serde_json::to_vec(fork).map_err(|_| "cannot encode the state of a change")?;
    disk::write_private(&paths::writer_fork(home), &bytes)
        .map_err(|error| format!("the state of a stream change cannot be kept: {error}"))
}

/// Remove the plans, then the state file.
fn clear(home: &Path) -> Result<(), String> {
    drop_plans(home)?;
    disk::remove_private(&paths::writer_fork(home))
        .map_err(|error| format!("the state of a stream change cannot be removed: {error}"))
}

fn drop_plans(home: &Path) -> Result<(), String> {
    match std::fs::remove_dir_all(paths::writer_fork_plans(home)) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("an old stream change cannot be removed: {error}"))
        }
        _ => Ok(()),
    }
}

/// The cloud holds another file under a number of this home's stream. Ask for the change to a
/// new stream, and return what the turn reports. Asking again changes nothing.
pub(in crate::log_sync) async fn request(host: &Host) -> &'static str {
    match ask(host).await {
        Ok(()) => MOVING,
        Err(error) => {
            tracing::warn!(target: "lastdbd::log_sync", %error, "this home cannot change to a new stream");
            STUCK
        }
    }
}

async fn ask(host: &Host) -> Result<(), String> {
    let from = crate::device_identity::device_id(&host.home)?.to_hex();
    if let Some(fork) = load(&host.home)?.filter(|fork| fork.from == from) {
        let now = crate::log_sync::chain_grant::now_ms();
        if fork
            .refused_ms
            .is_some_and(|at| now.saturating_sub(at) < RETRY_MS)
        {
            return Err("the last start could not sign the unsent entries again".into());
        }
    }
    prepare::check(host).await?;
    let (to, refused_ms) = (None, None);
    save(
        &host.home,
        &Fork {
            from,
            to,
            refused_ms,
        },
    )?;
    if crate::in_process::reopen(&host.home) {
        Ok(())
    } else {
        Err("the node cannot restart now; its next start makes the change".into())
    }
}

/// The startup step, before the node serves. Nothing happens without a state file.
pub(in crate::log_sync) async fn at_start(host: &Arc<Host>) {
    if let Err(error) = Box::pin(step(host)).await {
        tracing::warn!(target: "lastdbd::log_sync", %error, "the change to a new stream did not finish");
    }
}

async fn step(host: &Host) -> Result<(), String> {
    let home = &host.home;
    let Some(fork) = load(home)? else {
        return Ok(());
    };
    let device = crate::device_identity::device_id(home)?;
    let from = device.to_hex();
    if fork.to.as_deref() == Some(from.as_str()) {
        return apply::all(host, &fork.from).await;
    }
    if fork.from != from {
        // The home got another id since, so it no longer writes the contested stream.
        return clear(home);
    }
    if fork.refused_ms.is_some() {
        return Ok(());
    }
    drop_plans(home)?;
    let to = crate::device_identity::random_device_id();
    if let Err(error) = prepare::all(host, to).await {
        let now = crate::log_sync::chain_grant::now_ms();
        let (to, refused_ms) = (None, Some(now));
        save(
            home,
            &Fork {
                from,
                to,
                refused_ms,
            },
        )?;
        drop_plans(home)?;
        return Err(error);
    }
    change(home, from, to)
}

/// Name the new device id. The plans are on disk, and no request reached a store yet.
fn change(home: &Path, from: String, to: StreamId) -> Result<(), String> {
    let fork = Fork {
        from,
        to: Some(to.to_hex()),
        refused_ms: None,
    };
    save(home, &fork)?;
    let replaced = crate::device_identity::replace(home, to);
    // The write may have reached the disk before it failed. The open stores sign with the old id.
    if crate::device_identity::device_id(home)? == to {
        crate::snapshot_move::open_again();
        return Ok(());
    }
    replaced
}

/// This device's open databases, when each of them can be looked at.
fn databases(host: &Host) -> Result<Vec<Arc<Database>>, String> {
    if let Some(closed) = host.databases.unavailable().first() {
        return Err(format!("database {} is not open", closed.id));
    }
    let databases = host.databases.all();
    for database in &databases {
        new_writer::check(host, database)?;
    }
    Ok(databases)
}

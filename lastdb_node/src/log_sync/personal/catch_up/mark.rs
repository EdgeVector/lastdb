//! The catch-up mark of a database and what is kept beside it while its store is replaced.

use std::path::{Path, PathBuf};

use disk_format::dto_sync::CatchUpMarkFile;
use fold_db::storage::disk_backup::accepted::{Entry, EntryFile, OwnStream};

use super::super::snapshot_disk_codec::{base_from_disk, base_to_disk};
use super::super::snapshot_manifest as manifest;
use super::super::snapshot_restore::SnapshotBase;
use super::super::snapshot_state::file_of;
use crate::host::cloud_sync::CatchUpStatus;
use crate::host::Host;
use crate::log_sync::relay::{not_reached, CallError};
use crate::profile::private_fs as disk;
use lastdb_api::StatusCatchUpPhase;

/// The mark of a database that is behind, beside its sync state.
pub(super) const MARK: &str = disk_format::layout::LOG_SYNC_RESTORE_PENDING_FILE;
/// The folder of the unsent entries of this device's own stream, kept while the store is replaced.
pub(super) const KEPT: &str = disk_format::layout::LOG_SYNC_RESTORE_OWN_DIR;
/// The mark holds device-local proposal (`share/mine/`) and grant (`operation/grant/`)
/// idempotency rows across snapshot replacement, so it is not small.
const MARK_LIMIT: usize = 64 << 20;
/// A signed entry of the spool, read back from the kept folder.
const ENTRY_LIMIT: usize = 8 << 20;

/// Where the catch-up of a database stands.
pub(super) enum Mark {
    /// The database is behind. The next start restores it. `cause` is why the last start
    /// did not, at `at_ms`.
    Behind { cause: Option<String>, at_ms: u64 },
    /// The own stream is kept and the store is being replaced by the snapshot.
    Replacing {
        own: Option<Own>,
        /// The snapshot that is installed: what the adopt checks the store against.
        base: Option<Box<SnapshotBase>>,
        /// Verified creation learned during first-snapshot join, retained until stored in the DB.
        creation: Option<Box<mutation_log::SignedEntry>>,
    },
    /// The restored store holds the own stream again. Its entries through `through` are still
    /// to be applied.
    Applying { through: u64 },
}

impl Mark {
    fn to_disk(&self) -> Result<CatchUpMarkFile, String> {
        Ok(match self {
            Self::Behind { cause, at_ms } => CatchUpMarkFile::Behind {
                cause: cause.clone(),
                at_ms: *at_ms,
            },
            Self::Replacing {
                own,
                base,
                creation,
            } => CatchUpMarkFile::Replacing {
                own: own.clone(),
                base: base.as_deref().map(|b| Box::new(base_to_disk(b))),
                creation: creation.as_deref().map(mutation_log::SignedEntry::to_text),
            },
            Self::Applying { through } => CatchUpMarkFile::Applying { through: *through },
        })
    }

    fn from_disk(file: CatchUpMarkFile) -> Result<Self, String> {
        let invalid = || "the catch-up mark of this database is not valid".to_owned();
        Ok(match file {
            CatchUpMarkFile::Behind { cause, at_ms } => Self::Behind { cause, at_ms },
            CatchUpMarkFile::Replacing {
                own,
                base,
                creation,
            } => Self::Replacing {
                own,
                base: base
                    .map(|b| base_from_disk(*b).map(Box::new).map_err(|_| invalid()))
                    .transpose()?,
                creation: creation
                    .map(|v| {
                        mutation_log::SignedEntry::from_text(&v)
                            .map(Box::new)
                            .map_err(|_| invalid())
                    })
                    .transpose()?,
            },
            CatchUpMarkFile::Applying { through } => Self::Applying { through },
        })
    }
}

/// This device's own stream of a database, as its store held it before the snapshot replaced it.
pub(super) use disk_format::dto_sync::CatchUpOwnStreamFile as Own;
pub(super) use disk_format::dto_sync::CatchUpUnsentEntryFile as Unsent;

/// The stream as the store takes it: the kept entries with their bytes.
pub(super) fn own_stream(own: &Own, dir: &Path) -> Result<OwnStream, String> {
    let mut unsent = Vec::with_capacity(own.unsent.len());
    for entry in &own.unsent {
        let signed = disk::read_limited(&entry_path(dir, entry.seq), ENTRY_LIMIT)
            .ok()
            .flatten()
            .ok_or("a kept entry of this device's own stream is missing")?;
        unsent.push(Entry {
            sequence: entry.seq,
            signed,
            file: entry.file.as_ref().map(|(sha256, bytes)| EntryFile {
                path: file_path(dir, entry.seq),
                sha256: sha256.clone(),
                bytes: *bytes,
            }),
            extra_files: Vec::new(),
        });
    }
    Ok(OwnStream {
        head: own.head.clone(),
        sent: own.sent,
        unsent,
    })
}

pub(super) fn entry_path(dir: &Path, sequence: u64) -> PathBuf {
    dir.join(format!(
        "{sequence:020}{}",
        disk_format::layout::LOG_SYNC_RESTORE_OWN_ENTRY_SUFFIX
    ))
}

pub(super) fn file_path(dir: &Path, sequence: u64) -> PathBuf {
    dir.join(format!(
        "{sequence:020}{}",
        disk_format::layout::LOG_SYNC_RESTORE_OWN_FILE_SUFFIX
    ))
}

pub(super) fn now_ms() -> u64 {
    crate::log_sync::chain_grant::now_ms()
}

pub(super) fn read_mark(home: &Path, database_id: &str) -> Result<Option<Mark>, String> {
    let bytes = disk::read_limited(&file_of(home, database_id, MARK), MARK_LIMIT)
        .map_err(|error| format!("the catch-up mark of this database cannot be read: {error}"))?;
    bytes
        .map(|bytes| {
            let wire: CatchUpMarkFile = serde_json::from_slice(&bytes)
                .map_err(|_| "the catch-up mark of this database is not valid".to_owned())?;
            Mark::from_disk(wire)
        })
        .transpose()
}

pub(in crate::log_sync::personal) fn has_mark(
    home: &Path,
    database_id: &str,
) -> Result<bool, String> {
    Ok(read_mark(home, database_id)?.is_some())
}

pub(in crate::log_sync::personal) fn is_replacing(
    home: &Path,
    database_id: &str,
) -> Result<bool, String> {
    Ok(matches!(
        read_mark(home, database_id)?,
        Some(Mark::Replacing { .. })
    ))
}

pub(in crate::log_sync::personal) fn replacing_creation(
    home: &Path,
    database_id: &str,
) -> Result<Option<mutation_log::SignedEntry>, String> {
    match read_mark(home, database_id)? {
        Some(Mark::Replacing { creation, .. }) => Ok(creation.map(|entry| *entry)),
        _ => Ok(None),
    }
}

pub(super) fn write_mark(host: &Host, database_id: &str, mark: &Mark) -> Result<(), String> {
    let wire = mark.to_disk()?;
    let bytes = serde_json::to_vec(&wire).map_err(|_| "cannot encode the catch-up mark")?;
    disk::write_private(&file_of(&host.home, database_id, MARK), &bytes).map_err(|error| {
        format!("the catch-up mark of this database cannot be written: {error}")
    })?;
    show(host, database_id, mark);
    say(database_id, phase_name(phase(mark)));
    Ok(())
}

fn phase(mark: &Mark) -> StatusCatchUpPhase {
    match mark {
        Mark::Behind { .. } => StatusCatchUpPhase::Behind,
        Mark::Replacing { .. } => StatusCatchUpPhase::Replacing,
        Mark::Applying { .. } => StatusCatchUpPhase::Applying,
    }
}

fn phase_name(phase: StatusCatchUpPhase) -> &'static str {
    match phase {
        StatusCatchUpPhase::Behind => "behind",
        StatusCatchUpPhase::Replacing => "replacing",
        StatusCatchUpPhase::Applying => "applying",
        StatusCatchUpPhase::Unknown => "unknown",
    }
}

/// Show the mark of a database in `/api/v2/status` (`cloud_sync.databases.<id>.catch_up`). A
/// write of the mark shows it; a start and a turn show the mark they find, which an earlier
/// run of the node can have left.
pub(super) fn show(host: &Host, database_id: &str, mark: &Mark) {
    let (own_through, cause) = match mark {
        Mark::Behind { cause, .. } => (None, cause.clone()),
        Mark::Replacing { .. } => (None, None),
        Mark::Applying { through } => (Some(*through), None),
    };
    let status = CatchUpStatus {
        phase: phase(mark),
        own_through,
        cause,
        relay_reached: None,
    };
    host.cloud_sync.record_catch_up(database_id, Some(status));
}

/// Adoption of an installed snapshot failed while `Mark::Replacing` remains on disk.
/// Record the cause in `/api/v2/status` without overwriting the preserved mark.
pub(super) fn replacing_failed(host: &Host, database_id: &str, error: &CallError) {
    let status = CatchUpStatus {
        phase: StatusCatchUpPhase::Replacing,
        own_through: None,
        cause: Some(error.message.clone()),
        relay_reached: Some(!not_reached(error)),
    };
    host.cloud_sync.record_catch_up(database_id, Some(status));
}

/// The store holds the snapshot, and the read of this device's own entries through `through`
/// ended with `error`. The node serves the store without them, and `/api/v2/status` says so, and
/// whether the relay was reached.
pub(super) fn waits(host: &Host, database_id: &str, through: u64, error: &CallError) {
    let status = CatchUpStatus {
        phase: StatusCatchUpPhase::Applying,
        own_through: Some(through),
        cause: Some(error.message.clone()),
        relay_reached: Some(!not_reached(error)),
    };
    host.cloud_sync.record_catch_up(database_id, Some(status));
}

/// Say on standard output where the catch-up of a database stands, as the restart in place is
/// said: one line for each change of the mark. The log of the node carries no message text.
pub(super) fn say(database_id: &str, phase: &str) {
    use std::io::Write as _;
    let _ = writeln!(
        std::io::stdout().lock(),
        "lastdbd: catch-up of {database_id}: {phase}"
    );
}

/// How long ago the mark of the database was written. `None` when there is none.
pub(super) fn age(home: &Path, database_id: &str) -> Option<std::time::Duration> {
    std::fs::metadata(file_of(home, database_id, MARK))
        .and_then(|held| held.modified())
        .ok()
        .and_then(|at| at.elapsed().ok())
}

/// The catch-up ended: the mark goes, then what was kept for it.
pub(super) fn clear(host: &Host, database_id: &str) -> Result<(), String> {
    let home = &host.home;
    disk::remove_private(&file_of(home, database_id, MARK)).map_err(|error| {
        format!("the catch-up mark of this database cannot be removed: {error}")
    })?;
    let _ = manifest::remove_tree(&file_of(home, database_id, KEPT));
    host.cloud_sync.record_catch_up(database_id, None);
    say(database_id, "done");
    Ok(())
}

//! What a snapshot leaves on disk beside the sync state, and the requests for one.
//!
//! `snapshot-request` holds the nonce of a request that waits, `snapshot-result`
//! the answer to the last request, `snapshot-error` why it failed, and
//! `snapshot-last.json` the manifest and positions of the last snapshot this
//! device published.
//! None of them is part of the store, so a restored device starts with none.

use std::path::Path;

use mutation_log::{GrantState, Operation, SnapshotThrough};

use super::snapshot_disk_codec::last_from_disk;
use super::snapshot_manifest::Manifest;
use crate::host::cloud_sync::disk_convert;
use crate::host::Host;
use crate::profile::private_fs as disk;

pub(super) const LAST_LIMIT: usize = relay_protocol::MANIFEST_LIMIT as usize + 1024 * 1024;

/// What a published snapshot looked like. It is also the answer to a request.
pub(super) use disk_format::dto_sync::SnapshotReportFile as Report;

/// The last snapshot this device published, kept beside the request files. It is
/// not part of the store, so a restored device starts with none.
pub(super) struct Last {
    /// The sequence number of this device's own stream at the cut.
    pub(super) seq: u64,
    /// Relay origin (`scheme://host[:port]`) where `manifest` was uploaded.
    pub(super) relay: Option<String>,
    pub(super) through: Vec<SnapshotThrough>,
    pub(super) manifest: Manifest,
    pub(super) report: Report,
}

pub(super) fn dir(home: &Path, database_id: &str) -> std::path::PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR)
        .join(database_id)
}

pub(super) fn file_of(home: &Path, database_id: &str, name: &str) -> std::path::PathBuf {
    dir(home, database_id).join(name)
}

/// The files of one kind of request beside the sync state: the nonce of a request that waits,
/// the answer to the last request, and why it failed.
pub(super) struct RequestFiles {
    request: &'static str,
    result: &'static str,
    error: &'static str,
    /// What is asked for, as the messages name it.
    what: &'static str,
    /// What the node does to serve the request. `admit` says whether this
    /// node's key may do it in the database.
    operation: Operation<'static>,
}

/// A request for a snapshot now (`lastdb cloud snapshot`).
pub(super) const SNAPSHOT: RequestFiles = RequestFiles {
    request: disk_format::layout::LOG_SYNC_SNAPSHOT_REQUEST_FILE,
    result: disk_format::layout::LOG_SYNC_SNAPSHOT_RESULT_FILE,
    error: disk_format::layout::LOG_SYNC_SNAPSHOT_ERROR_FILE,
    what: "snapshot",
    operation: Operation::DepositSegment,
};

fn is_valid_nonce(nonce: &str) -> bool {
    nonce.len() == 32
        && nonce
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl RequestFiles {
    /// The nonce of the request that waits, if any.
    pub(super) fn waiting(&self, home: &Path, database_id: &str) -> Option<String> {
        disk::read_limited(&file_of(home, database_id, self.request), 64)
            .ok()
            .flatten()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .filter(|nonce| is_valid_nonce(nonce))
    }

    fn check_previous(&self, home: &Path, database_id: &str) -> Result<(), String> {
        let path = file_of(home, database_id, self.result);
        if let Some(bytes) = disk::read_limited(&path, LAST_LIMIT)
            .map_err(|_| format!("cannot read the existing {} result", self.what))?
        {
            serde_json::from_slice::<disk_format::dto_sync::AsyncOpResultFile>(&bytes).map_err(
                |_| format!("unreadable {} result may require a newer LastDB", self.what),
            )?;
        }
        Ok(())
    }

    /// Ask now. Returns the database id and the nonce that names the request.
    pub(super) fn ask(
        &self,
        host: &Host,
        selector: Option<&str>,
    ) -> Result<(String, String), String> {
        let database_id = selected(host, selector)?;
        let given = host
            .owned
            .row_of(&database_id)
            .is_some_and(|row| matches!(row.read_key, crate::host::owned::ReadKey::Given { .. }));
        // A store with no author keeps no signed log yet unless registered as a foreign share.
        let admitted = !given
            && crate::database_author::of(&host.home, &database_id)
                .is_none_or(|author| author.admits(&GrantState::empty(), 0, self.operation));
        if !admitted {
            return Err(NOT_ADMITTED.to_owned());
        }
        self.check_previous(&host.home, &database_id)?;
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let _ = disk::remove_private(&file_of(&host.home, &database_id, self.result));
        let _ = disk::remove_private(&file_of(&host.home, &database_id, self.error));
        disk::write_private(
            &file_of(&host.home, &database_id, self.request),
            nonce.as_bytes(),
        )
        .map_err(|_| format!("cannot save the {} request", self.what))?;
        Ok((database_id, nonce))
    }

    /// The state of the request `nonce` for the database `selector` names: ready with its
    /// report, failed, or neither yet.
    pub(super) fn state(
        &self,
        host: &Host,
        selector: Option<&str>,
        nonce: &str,
    ) -> Result<lastdb_api::BackupSnapshotGetReply, String> {
        let database_id = selected(host, selector)?;
        let read = |name: &str| {
            disk::read_limited(&file_of(&host.home, &database_id, name), LAST_LIMIT)
                .ok()
                .flatten()
        };
        if let Some(result) = read(self.result) {
            // The result file holds the request nonce and the report of the snapshot or the
            // sweep; the reply carries them as the API's report type.
            let answer: disk_format::dto_sync::AsyncOpResultFile =
                serde_json::from_slice(&result).map_err(|_| format!("bad {} result", self.what))?;
            if answer.request() == nonce {
                return Ok(lastdb_api::BackupSnapshotGetReply {
                    ready: true,
                    database: Some(database_id),
                    report: Some(disk_convert::report_from_disk(answer)),
                    error: None,
                });
            }
        }
        let error = read(self.error)
            .and_then(|bytes| {
                serde_json::from_slice::<disk_format::dto_sync::AsyncOpErrorFile>(&bytes).ok()
            })
            .and_then(|entry| (entry.request == nonce).then_some(entry.error));
        Ok(lastdb_api::BackupSnapshotGetReply {
            ready: false,
            database: None,
            report: None,
            error,
        })
    }

    /// Record the answer of a request, then retire the request if it is still the same one.
    pub(super) fn finish<T: disk_convert::AsyncReport>(
        &self,
        home: &Path,
        database_id: &str,
        nonce: &str,
        report: &T,
    ) -> Result<(), String> {
        let path = file_of(home, database_id, self.result);
        self.check_previous(home, database_id)?;
        let answer = report.result(nonce);
        let bytes = serde_json::to_vec(&answer).map_err(|_| "cannot encode the report")?;
        disk::write_private(&path, &bytes)
            .map_err(|_| format!("cannot record the {} result", self.what))?;
        self.retire(home, database_id, nonce)
            .map_err(|_| format!("cannot retire the {} request", self.what))
    }

    /// Record why the request `nonce` failed, and retire it. A newer request may have replaced
    /// it while the work ran, and it keeps its file and its own answer.
    pub(super) fn fail(&self, home: &Path, database_id: &str, nonce: &str, error: &str) {
        let path = file_of(home, database_id, self.request);
        if disk::read_limited(&path, 64).ok().flatten().as_deref() == Some(nonce.as_bytes()) {
            let entry = disk_format::dto_sync::AsyncOpErrorFile {
                request: nonce.to_owned(),
                error: error.to_owned(),
            };
            if let Ok(bytes) = serde_json::to_vec(&entry) {
                let _ = disk::write_private(&file_of(home, database_id, self.error), &bytes);
            }
            let _ = self.retire(home, database_id, nonce);
        }
    }

    fn retire(&self, home: &Path, database_id: &str, nonce: &str) -> std::io::Result<()> {
        let path = file_of(home, database_id, self.request);
        let same =
            disk::read_limited(&path, 64).ok().flatten().as_deref() == Some(nonce.as_bytes());
        if same {
            disk::remove_private(&path)?;
        }
        Ok(())
    }
}

/// What a request answers when `admit` does not let this node's key serve it.
pub(crate) const NOT_ADMITTED: &str = "this node's key may not publish a snapshot of this database";

/// The database a request names: the default one (no selector, or `personal`), or any
/// database of this node, by id or by name. What the node may do there is asked of `admit`
/// when the request is made.
fn selected(host: &Host, selector: Option<&str>) -> Result<String, String> {
    match selector {
        None | Some("personal") => Ok(host.owned.default_id().to_owned()),
        Some(selector) => host
            .database_id(selector)
            .map_err(|none| none.code().1.to_owned()),
    }
}

/// Ask for a snapshot now. Returns the database id and the nonce that names the request.
pub(crate) fn request(host: &Host, selector: Option<&str>) -> Result<(String, String), String> {
    let (database_id, nonce) = SNAPSHOT.ask(host, selector)?;
    Ok((database_id, nonce))
}

/// The state of the snapshot request `nonce` of the database `selector` names (the personal
/// database by default): ready with its report, failed, or neither yet.
pub(crate) fn status(
    host: &Host,
    selector: Option<&str>,
    nonce: &str,
) -> Result<lastdb_api::BackupSnapshotGetReply, String> {
    SNAPSHOT.state(host, selector, nonce)
}

pub(super) fn load_last(home: &Path, database_id: &str) -> Result<Option<Last>, String> {
    let Some(bytes) = disk::read_limited(
        &file_of(
            home,
            database_id,
            disk_format::layout::LOG_SYNC_SNAPSHOT_LAST_FILE,
        ),
        LAST_LIMIT,
    )
    .map_err(|_| "cannot read the last snapshot record".to_owned())?
    else {
        return Ok(None);
    };
    let wire: disk_format::dto_sync::SnapshotLastFile = serde_json::from_slice(&bytes)
        .map_err(|_| "the last snapshot record is invalid".to_owned())?;
    last_from_disk(wire)
        .map(Some)
        .map_err(|_| "the last snapshot record is invalid".to_owned())
}

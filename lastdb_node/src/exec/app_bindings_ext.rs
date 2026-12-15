//! `POST /app/v5/x/app_bind` validation and launcher socket-directory helpers.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fold_db::access::AccessContext;
use lastdb_api::{
    AppBindExtensionReply, AppBindExtensionRequest, AppBindReply, AppBindRequest, Error, ErrorCode,
    APP_API_VERSION,
};

use super::app_bindings::{AppBinding, AppBindings};
use super::{app_api, app_data, reply};
use crate::host::app_grants::{AppGrant, AppGrants};
use crate::host::Host;
use crate::lastdb_uds::uds_http::UdsRequest;

fn denied(message: &'static str) -> reply::HostError {
    reply::HostError::new(ErrorCode::PermissionDenied, message)
}

/// Refuse to bind an app that registered with another app API version than this node serves.
fn require_app_api_version(grant: &AppGrant) -> Result<(), reply::HostError> {
    if grant.app_api_version == APP_API_VERSION {
        return Ok(());
    }
    Err(reply::HostError::new(
        ErrorCode::VersionMismatch,
        format!(
            "the app {} declares app API version {}; this node serves version {APP_API_VERSION}",
            grant.app, grant.app_api_version
        ),
    ))
}

pub(super) fn serve_owner_bind(
    bindings: &AppBindings,
    bind: AppBindRequest,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<AppBindReply, Error> {
    let result = (|| {
        if !ctx.is_owner {
            return Err(denied("the owner binds the app socket"));
        }
        let grant = host
            .app_grants
            .get(&bind.app)
            .ok_or_else(|| denied("install and register the app first"))?;
        require_app_api_version(&grant)?;
        let base = grant
            .data_dir
            .as_deref()
            .ok_or_else(|| denied("the app grant has no data directory"))?;
        let consumer_pid = request_consumer_pid(req);
        let launcher_dir = req
            .header(lastdb_api::limits::headers::X_LASTDB_LAUNCHER_DIR)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let register_only = req
            .header(lastdb_api::limits::headers::X_LASTDB_REGISTER_ONLY)
            .map(str::trim)
            == Some("1");
        if let Some(dir_name) = launcher_dir {
            if !grant.extensions.contains("app_bind") {
                return Err(reply::HostError::new(
                    ErrorCode::PermissionDenied,
                    format!(
                        "the app {} did not declare the extension app_bind",
                        grant.app
                    ),
                ));
            }
            bindings.register_launcher_dir(dir_name, Some(&bind.app), consumer_pid)?;
        }
        bindings.reap_stale_before_bind(
            &host.app_grants,
            &bind.app,
            base,
            launcher_dir.map(|_| bind.app.as_str()),
            launcher_dir,
        );
        if register_only {
            return Ok((String::new(), String::new()));
        }
        let (database, data) = match bind.database.as_deref() {
            Some(db) => {
                let database = app_api::target(Some(db), host)?.id;
                let data = app_data::bound_dir(base, &host.home, &database)?;
                (Some(Arc::from(database)), data)
            }
            None => (None, base.to_path_buf()),
        };
        let binding = Arc::new(AppBinding::new(
            bind.app,
            database,
            base.to_path_buf(),
            data,
        ));
        bindings.start_in(binding, None, None, consumer_pid)
    })();
    let (socket, data_dir) = result?;
    Ok(AppBindReply { socket, data_dir })
}

const MAX_VERIFIED_SESSIONS: usize = 1024;
const MAX_TRACKED_PIDS: usize = 32;

pub(super) struct ConsumerTracker {
    pids: BTreeSet<i32>,
    untracked: bool,
}

impl ConsumerTracker {
    pub(super) fn new(consumer_pid: Option<i32>) -> Self {
        let mut pids = BTreeSet::new();
        if let Some(pid) = consumer_pid {
            pids.insert(pid);
        }
        Self {
            pids,
            untracked: consumer_pid.is_none(),
        }
    }

    pub(super) fn record(&mut self, consumer_pid: Option<i32>) {
        self.pids.retain(|&pid| pid_or_pgrp_alive(pid));
        let Some(pid) = consumer_pid else {
            self.untracked = true;
            return;
        };
        if self.pids.contains(&pid) {
            return;
        }
        if self.pids.len() >= MAX_TRACKED_PIDS {
            self.untracked = true;
            return;
        }
        self.pids.insert(pid);
    }

    pub(super) fn known_exited(&self) -> bool {
        !self.untracked
            && !self.pids.is_empty()
            && self.pids.iter().all(|&pid| !pid_or_pgrp_alive(pid))
    }
}

fn request_consumer_pid(req: &UdsRequest) -> Option<i32> {
    req.header(lastdb_api::limits::headers::X_LASTDB_CONSUMER_PID)
        .and_then(|val| val.trim().parse::<i32>().ok())
        .filter(|&pid| pid > 1)
}

fn signal_zero_alive(target: libc::pid_t) -> bool {
    // SAFETY: signal 0 checks same-UID process or process-group existence without delivering a signal.
    unsafe { libc::kill(target, 0) == 0 }
}

fn pid_or_pgrp_alive(pid: i32) -> bool {
    pid > 1 && (signal_zero_alive(pid) || signal_zero_alive(-pid))
}

#[derive(Default)]
pub(super) struct LauncherSessions {
    active_dirs: BTreeSet<PathBuf>,
    verified: VecDeque<(String, Option<String>)>,
    owners: BTreeMap<String, ConsumerTracker>,
}

impl LauncherSessions {
    fn is_verified(&self, name: &str, caller: Option<&str>) -> bool {
        self.verified
            .iter()
            .any(|(dir, owner)| dir == name && owner.as_deref() == caller)
    }

    fn record_verified(&mut self, name: &str, caller: Option<&str>) {
        self.verified
            .retain(|(dir, owner)| !(dir == name && owner.as_deref() == caller));
        if self.verified.len() >= MAX_VERIFIED_SESSIONS {
            self.verified.pop_front();
        }
        self.verified
            .push_back((name.to_owned(), caller.map(str::to_owned)));
    }

    pub(super) fn register_owner(
        &mut self,
        name: &str,
        caller: Option<&str>,
        consumer_pid: Option<i32>,
    ) -> Result<(), reply::HostError> {
        self.ensure_or_restore(name, caller)?;
        match self.owners.get_mut(name) {
            Some(tracker) => tracker.record(consumer_pid),
            None => {
                self.owners
                    .insert(name.to_owned(), ConsumerTracker::new(consumer_pid));
            }
        }
        Ok(())
    }

    pub(super) fn ensure_or_restore(
        &mut self,
        name: &str,
        caller: Option<&str>,
    ) -> Result<PathBuf, reply::HostError> {
        if !valid_launcher_dir(name) {
            return Err(reply::HostError::new(
                ErrorCode::InvalidRequest,
                "invalid launcher_dir",
            ));
        }
        let directory = Path::new("/tmp").join(name);
        let meta = match std::fs::symlink_metadata(&directory) {
            Ok(meta) => meta,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                if !self.is_verified(name, caller) {
                    return Err(reply::HostError::new(
                        ErrorCode::InvalidRequest,
                        "launcher_dir must name an existing private directory under /tmp",
                    ));
                }
                std::fs::DirBuilder::new()
                    .mode(0o700)
                    .create(&directory)
                    .map_err(|err| {
                        reply::HostError::internal(format!(
                            "could not restore launcher socket directory: {err}"
                        ))
                    })?;
                std::fs::symlink_metadata(&directory).map_err(|err| {
                    reply::HostError::internal(format!(
                        "could not stat restored launcher socket directory: {err}"
                    ))
                })?
            }
            Err(error) => {
                return Err(reply::HostError::internal(format!(
                    "could not stat launcher socket directory: {error}"
                )));
            }
        };
        verify_private_user_dir(&meta)?;
        self.record_verified(name, caller);
        self.active_dirs.insert(directory.clone());
        Ok(directory)
    }

    pub(super) fn prune(
        &mut self,
        still_used: &BTreeSet<&str>,
        touched_dirs: &BTreeSet<String>,
        active_launcher_dir: Option<&str>,
        grants: &AppGrants,
    ) {
        self.verified.retain(|(_, owner)| {
            owner
                .as_deref()
                .is_none_or(|app_id| grants.get(app_id).is_some())
        });
        let mut candidates: BTreeSet<String> = touched_dirs.clone();
        for (dir_name, tracker) in &self.owners {
            if tracker.known_exited() {
                candidates.insert(dir_name.clone());
            }
        }
        for dir_name in candidates {
            if Some(dir_name.as_str()) != active_launcher_dir
                && !still_used.contains(dir_name.as_str())
            {
                let dir = Path::new("/tmp").join(&dir_name);
                if !std::fs::remove_dir(&dir).is_err_and(|err| err.kind() != ErrorKind::NotFound) {
                    self.active_dirs.remove(&dir);
                    self.owners.remove(&dir_name);
                }
            }
        }
    }

    pub(super) fn take_active(&mut self) -> BTreeSet<PathBuf> {
        self.owners.clear();
        self.verified.clear();
        std::mem::take(&mut self.active_dirs)
    }
}

pub(super) fn serve_app_bind(
    bindings: &AppBindings,
    bind: AppBindExtensionRequest,
    req: &UdsRequest,
    host: &Host,
    calling_grant: Option<&AppGrant>,
) -> Result<AppBindExtensionReply, Error> {
    let result = (|| {
        if let Some(caller) = calling_grant {
            if !caller.extensions.contains("app_bind") {
                return Err(reply::HostError::new(
                    ErrorCode::PermissionDenied,
                    format!(
                        "the app {} did not declare the extension app_bind",
                        caller.app
                    ),
                ));
            }
        }
        let caller_id = calling_grant.map(|g| g.app.as_str());
        if let Some(dir_name) = bind.launcher_dir.as_deref() {
            bindings.check_launcher_dir(dir_name, caller_id)?;
        }
        let grant = host
            .app_grants
            .get(&bind.app)
            .ok_or_else(|| denied("install and register the app first"))?;
        require_app_api_version(&grant)?;
        let base = grant
            .data_dir
            .as_deref()
            .ok_or_else(|| denied("the app grant has no data directory"))?;
        let (database, data) = match bind.database.as_deref() {
            Some(db) => {
                let database = app_api::target(Some(db), host)?.id;
                let data = app_data::bound_dir(base, &host.home, &database)?;
                (Some(Arc::from(database)), data)
            }
            None => (None, base.to_path_buf()),
        };
        let launcher_dir = bind.launcher_dir;
        bindings.reap_stale_before_bind(
            &host.app_grants,
            &bind.app,
            base,
            caller_id,
            launcher_dir.as_deref(),
        );
        let binding = Arc::new(AppBinding::new(
            bind.app,
            database,
            base.to_path_buf(),
            data,
        ));
        bindings.start_in(
            binding,
            caller_id,
            launcher_dir.as_deref(),
            request_consumer_pid(req),
        )
    })();
    let (socket, data_dir) = result?;
    Ok(AppBindExtensionReply { socket, data_dir })
}

pub(super) fn valid_launcher_dir(name: &str) -> bool {
    let Some(hex) = name.strip_prefix("lastdb-launched-") else {
        return false;
    };
    hex.len() == 32
        && hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn verify_private_user_dir(meta: &std::fs::Metadata) -> Result<(), reply::HostError> {
    // SAFETY: `geteuid()` has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let private_mode = (meta.permissions().mode() & 0o077) == 0;
    if !meta.is_dir() || meta.file_type().is_symlink() || meta.uid() != uid || !private_mode {
        return Err(denied(
            "launcher_dir is not a private directory owned by this user",
        ));
    }
    Ok(())
}

pub(super) fn eviction_tier(
    entry_launcher_dir: Option<&str>,
    entry_caller: Option<&str>,
    caller: Option<&str>,
    launcher_dir: Option<&str>,
) -> u8 {
    if launcher_dir.is_some() && entry_launcher_dir == launcher_dir {
        0
    } else if caller.is_some() && entry_caller == caller {
        1
    } else if entry_launcher_dir.is_some() {
        2
    } else {
        3
    }
}

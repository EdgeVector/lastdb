//! `POST /v1/x/app_bind` validation and launcher socket-directory helpers.

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use lastdb_api::{AppBindExtensionReply, AppBindExtensionRequest};

use super::app_bindings::{AppBinding, AppBindings};
use super::{app_api, app_data, reply};
use crate::host::app_grants::AppGrant;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

pub(super) fn serve_app_bind(
    bindings: &AppBindings,
    req: &UdsRequest,
    host: &Host,
    calling_grant: Option<&AppGrant>,
) -> UdsResponse {
    let result = (|| {
        if let Some(caller) = calling_grant {
            if !caller.extensions.contains("app_bind") {
                return Err(reply::HostError::new(
                    403,
                    format!(
                        "the app {} did not declare the extension app_bind",
                        caller.app
                    ),
                ));
            }
        }
        let bind: AppBindExtensionRequest = serde_json::from_slice(&req.body)
            .map_err(|error| reply::HostError::new(400, format!("invalid app binding: {error}")))?;
        if let Some(dir_name) = bind.launcher_dir.as_deref() {
            ensure_launcher_dir(dir_name)?;
        }
        let grant = host
            .app_grants
            .get(&bind.app)
            .ok_or_else(|| reply::HostError::new(403, "install and register the app first"))?;
        let base = grant
            .data_dir
            .as_deref()
            .ok_or_else(|| reply::HostError::new(403, "the app grant has no data directory"))?;
        let (database, data) = match bind.database.as_deref() {
            Some(db) => {
                let database = app_api::target(Some(db), host)?.id;
                let data = app_data::bound_dir(base, &host.home, &database)?;
                (Some(Arc::from(database)), data)
            }
            None => (None, base.to_path_buf()),
        };
        let caller_id = calling_grant.map(|g| g.app.as_str());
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
        bindings.start_in(binding, caller_id, launcher_dir.as_deref())
    })();
    match result {
        Ok((socket, data_dir)) => reply::json_ok(&AppBindExtensionReply { socket, data_dir }),
        Err(error) => app_api::fail(&error),
    }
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

pub(super) fn ensure_launcher_dir(name: &str) -> Result<PathBuf, reply::HostError> {
    if !valid_launcher_dir(name) {
        return Err(reply::HostError::new(400, "invalid launcher_dir"));
    }
    let directory = Path::new("/tmp").join(name);
    let meta = match std::fs::symlink_metadata(&directory) {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Err(reply::HostError::new(
                400,
                "launcher_dir must name an existing private directory under /tmp",
            ));
        }
        Err(error) => {
            return Err(reply::HostError::internal(format!(
                "could not stat launcher socket directory: {error}"
            )));
        }
    };
    // SAFETY: `geteuid()` has no preconditions.
    let uid = unsafe { libc::geteuid() };
    let private_mode = (meta.permissions().mode() & 0o077) == 0;
    if !meta.is_dir() || meta.file_type().is_symlink() || meta.uid() != uid || !private_mode {
        return Err(reply::HostError::new(
            403,
            "launcher_dir is not a private directory owned by this user",
        ));
    }
    Ok(directory)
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

pub(super) fn prune_launcher_dirs(
    still_used: &BTreeSet<&str>,
    launcher_dirs: &mut BTreeSet<PathBuf>,
    touched_dirs: &BTreeSet<String>,
    active_launcher_dir: Option<&str>,
) {
    for dir_name in touched_dirs {
        if Some(dir_name.as_str()) != active_launcher_dir && !still_used.contains(dir_name.as_str())
        {
            let dir = Path::new("/tmp").join(dir_name);
            if !std::fs::remove_dir(&dir).is_err_and(|err| err.kind() != ErrorKind::NotFound) {
                launcher_dirs.remove(&dir);
            }
        }
    }
}

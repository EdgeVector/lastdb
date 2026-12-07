//! `POST /v1/x/app_bind` validation and launcher socket-directory helpers.

use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _, PermissionsExt as _};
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
            if !valid_launcher_dir(dir_name) {
                return Err(reply::HostError::new(400, "invalid launcher_dir"));
            }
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
        bindings.reap_stale_before_bind(&host.app_grants, &bind.app, base);
        let launcher_dir = bind.launcher_dir;
        let binding = Arc::new(AppBinding::new(
            bind.app,
            database,
            base.to_path_buf(),
            data,
        ));
        bindings.start_in(binding, launcher_dir.as_deref())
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
    match std::fs::DirBuilder::new().mode(0o700).create(&directory) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(reply::HostError::internal(format!(
                "could not create launcher socket directory: {error}"
            )));
        }
    }
    let meta = std::fs::symlink_metadata(&directory).map_err(|error| {
        reply::HostError::internal(format!("could not stat launcher socket directory: {error}"))
    })?;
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

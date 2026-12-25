//! Launcher session directory, inherited bound sockets, and `/app/v6/x/app_bind` fallback.

use std::collections::BTreeMap;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, Once};

use super::{bind_error, AppPaths, BindError, BoundReply, ENV_BOUND_APP_SOCKETS};
use crate::app_sandbox;
use crate::uds_client::Client;
use lastdb_api::limits::headers::{X_LASTDB_APP, X_LASTDB_CONSUMER_PID};

pub(super) const ENV_LAUNCHER_SOCKET_PATH: &str =
    lastdb_api::LaunchEnvironment::LASTDB_LAUNCHER_SOCKET_PATH;
pub(super) const ENV_LAUNCHER_DIR: &str = lastdb_api::LaunchEnvironment::LASTDB_LAUNCHER_DIR;

static PENDING_LAUNCHER_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);
static ATEXIT_REGISTERED: Once = Once::new();

extern "C" fn cleanup_unexeced_launcher_dir() {
    if let Ok(mut guard) = PENDING_LAUNCHER_DIR.lock() {
        if let Some(dir_path) = guard.take() {
            let _ = std::fs::remove_dir(dir_path);
        }
    }
}

pub(super) fn create_launcher_dir() -> Result<(String, PathBuf), String> {
    let dir_name = format!("lastdb-launched-{}", uuid::Uuid::new_v4().simple());
    let dir_path = PathBuf::from("/tmp").join(&dir_name);
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&dir_path)
        .map_err(|error| format!("could not create {}: {error}", dir_path.display()))?;
    let ok = std::fs::symlink_metadata(&dir_path)
        .is_ok_and(|meta| meta.is_dir() && !meta.file_type().is_symlink());
    if !ok {
        let _ = std::fs::remove_dir(&dir_path);
        return Err(format!(
            "launcher directory must be a directory and not a symlink: {}",
            dir_path.display()
        ));
    }
    ATEXIT_REGISTERED.call_once(|| {
        // SAFETY: `cleanup_unexeced_launcher_dir` is a valid C-ABI atexit callback;
        // a successful `execve` replaces the process image without invoking it.
        unsafe {
            libc::atexit(cleanup_unexeced_launcher_dir);
        }
    });
    if let Ok(mut slot) = PENDING_LAUNCHER_DIR.lock() {
        if let Some(prev) = slot.replace(dir_path.clone()) {
            let _ = std::fs::remove_dir(prev);
        }
    }
    Ok((dir_name, dir_path))
}

fn child_env_str(child: &Command, key: &str) -> Option<String> {
    let key = std::ffi::OsStr::new(key);
    child
        .get_envs()
        .find_map(|(k, v)| (k == key).then_some(v)?)
        .and_then(|v| v.to_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn register_launcher_dir_with_daemon(child: &Command, dir_name: &str) {
    if app_sandbox::active_or_disabled() && has_launcher_socket() {
        return;
    }
    let (Some(home), Some(app_id)) = (
        child_env_str(child, lastdb_api::LaunchEnvironment::LASTDB_HOME),
        child_env_str(child, lastdb_api::LaunchEnvironment::LASTDB_APP),
    ) else {
        return;
    };
    // The daemon records the launcher directory for this app; the reply carries nothing.
    let _ = Client::owner(Path::new(&home))
        .timeout(std::time::Duration::from_secs(2))
        .header(X_LASTDB_CONSUMER_PID, std::process::id().to_string())
        .header(lastdb_api::limits::headers::X_LASTDB_LAUNCHER_DIR, dir_name)
        .header(lastdb_api::limits::headers::X_LASTDB_REGISTER_ONLY, "1")
        .call::<lastdb_api::route::AppsBindRoute>(&lastdb_api::AppBindRequest {
            app: app_id,
            database: None,
        });
}

/// A path as the text of an environment variable of the launch contract.
pub(super) fn utf8(path: &Path) -> Result<String, String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("{} is not UTF-8 text", path.display()))
}

/// Set on `child` exactly the variables `environment` holds.
fn set_environment(child: &mut Command, environment: &lastdb_api::LaunchEnvironment) {
    for (name, value) in environment.vars() {
        child.env(name, value);
    }
}

/// Set on `child` the variables of `environment`. For a launch with a launcher session,
/// register its directory with the node first and add the two launcher variables. A child
/// that does not get them does not inherit them from this process either.
pub(super) fn apply_launch_environment(
    child: &mut Command,
    mut environment: lastdb_api::LaunchEnvironment,
    declares_app_bind: bool,
    launcher: Option<(&str, &Path)>,
) -> Result<(), String> {
    set_environment(child, &environment);
    child
        .env_remove("LASTDB_SOCKET")
        .env_remove("XDG_STATE_HOME")
        .env_remove("XDG_CONFIG_HOME");
    if let Some((dir_name, socket)) = launcher {
        register_launcher_dir_with_daemon(child, dir_name);
        environment.lastdb_launcher_socket_path = Some(utf8(socket)?);
        environment.lastdb_launcher_dir = Some(dir_name.to_owned());
        set_environment(child, &environment);
    } else if !declares_app_bind {
        child
            .env_remove(ENV_LAUNCHER_SOCKET_PATH)
            .env_remove(ENV_LAUNCHER_DIR);
    }
    Ok(())
}

pub(super) fn has_launcher_socket() -> bool {
    std::env::var_os(ENV_LAUNCHER_SOCKET_PATH).is_some_and(|val| !val.is_empty())
}

/// True when this launch can bind the declared dependencies of the app it starts.
///
/// Outside an app sandbox the owner socket binds them. Inside one, only the launcher
/// socket of an app that declared `app_bind` can. An app that starts another app there
/// (on an organization database, say) binds that app's dependencies for the same
/// database. Without this the started app's dependency had no socket at all: its
/// command got `lastdb-unavailable.sock`.
pub(super) fn can_bind_dependencies() -> bool {
    !app_sandbox::active_or_disabled() || has_launcher_socket()
}

pub(super) fn existing_bound_map() -> BTreeMap<String, BoundReply> {
    let Some(raw) = std::env::var_os(ENV_BOUND_APP_SOCKETS) else {
        return BTreeMap::new();
    };
    serde_json::from_slice(raw.to_string_lossy().as_bytes()).unwrap_or_default()
}

pub(super) fn lookup_bound_env(home: &Path, app_id: &str) -> Option<AppPaths> {
    if let Some(entry) = existing_bound_map().remove(app_id) {
        let (socket, data_dir) = (PathBuf::from(entry.socket), PathBuf::from(entry.data_dir));
        if app_sandbox::is_external_socket(home, &socket) && socket.exists() {
            // A declared dependency runs as itself with its own data folder; the
            // caller's sandbox allows it.
            return Some(AppPaths {
                socket,
                data_dir,
                bound: true,
            });
        }
    }
    let socket = inherited_external_socket(home, app_id)?;
    let data_dir = std::env::var_os("LASTDB_APP_DATA")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| {
            crate::app_registry_index::managed::app_root(app_id)
                .ok()
                .map(|root| root.join("data"))
        })?;
    Some(AppPaths {
        socket,
        data_dir,
        bound: true,
    })
}

fn inherited_external_socket(home: &Path, app_id: &str) -> Option<PathBuf> {
    if !app_sandbox::active_or_disabled() {
        return None;
    }
    let same_app = std::env::var("LASTDB_APP").as_deref() == Ok(app_id)
        || std::env::var("LASTDB_APP_ID").as_deref() == Ok(app_id);
    if !same_app {
        return None;
    }
    let socket = PathBuf::from(std::env::var_os(lastdb_api::limits::sockets::SOCKET_RULE.path_env)?);
    (app_sandbox::is_external_socket(home, &socket) && socket.exists()).then_some(socket)
}

pub(super) fn try_bind_via_launcher(
    app: &str,
    database: Option<&str>,
) -> Result<AppPaths, BindError> {
    let Some(socket) = std::env::var_os(ENV_LAUNCHER_SOCKET_PATH)
        .filter(|val| !val.is_empty())
        .map(PathBuf::from)
    else {
        return Err(BindError::Unavailable(
            "launcher socket path is not set".into(),
        ));
    };
    let request = lastdb_api::AppBindExtensionRequest {
        app: app.to_owned(),
        database: database.map(str::to_owned),
        launcher_dir: std::env::var(ENV_LAUNCHER_DIR)
            .ok()
            .filter(|dir| !dir.is_empty()),
    };
    let caller_app = std::env::var("LASTDB_APP")
        .ok()
        .or_else(|| std::env::var("LASTDB_APP_ID").ok())
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty() && !val.contains(['\r', '\n']));
    let mut client = Client::at(socket)
        .timeout(std::time::Duration::from_secs(
            lastdb_node::lastdb_uds::DEFAULT_CLI_UDS_TIMEOUT_SECS,
        ))
        .header(X_LASTDB_CONSUMER_PID, std::process::id().to_string());
    if let Some(caller) = caller_app {
        client = client.header(X_LASTDB_APP, caller);
    }
    if !client.reachable() {
        return Err(BindError::Unavailable(format!(
            "launcher app binding: no launcher answers at {}",
            client.socket().display()
        )));
    }
    let reply = client
        .call::<lastdb_api::route::AppBindRoute>(&request)
        .map_err(|error| bind_error(&error, false))?;
    Ok(AppPaths {
        socket: PathBuf::from(reply.socket),
        data_dir: PathBuf::from(reply.data_dir),
        bound: true,
    })
}

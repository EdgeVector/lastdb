//! Launcher session directory, inherited bound sockets, and `/v1/x/app_bind` fallback.

use std::collections::BTreeMap;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Mutex, Once};

use super::{AppPaths, BindError, BoundReply, ENV_BOUND_APP_SOCKETS};
use crate::app_sandbox;
use crate::uds_client::{self, PostOutcome};

pub(super) const ENV_LAUNCHER_SOCKET_PATH: &str = "LASTDB_LAUNCHER_SOCKET_PATH";
pub(super) const ENV_LAUNCHER_DIR: &str = "LASTDB_LAUNCHER_DIR";

static PENDING_LAUNCHER_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);
static ATEXIT_REGISTERED: Once = Once::new();

extern "C" fn cleanup_unexeced_launcher_dir() {
    if let Ok(mut guard) = PENDING_LAUNCHER_DIR.lock() {
        if let Some(dir_path) = guard.take() {
            let _ = std::fs::remove_dir(dir_path);
        }
    }
}

pub(super) fn owner_bind_headers() -> String {
    format!(
        "{}: {}\r\nContent-Type: application/json\r\n",
        lastdb_api::limits::headers::X_LASTDB_CONSUMER_PID,
        std::process::id()
    )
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
        child_env_str(child, "LASTDB_HOME"),
        child_env_str(child, "LASTDB_APP"),
    ) else {
        return;
    };
    let owner_socket = lastdb_node::lastdb_uds::socket_path(Path::new(&home));
    let body = serde_json::json!({ "app": app_id });
    let headers = format!(
        "{}: {}\r\nX-LastDB-Launcher-Dir: {dir_name}\r\nX-LastDB-Register-Only: 1\r\nContent-Type: application/json\r\n",
        lastdb_api::limits::headers::X_LASTDB_CONSUMER_PID,
        std::process::id()
    );
    let _ = uds_client::post_json_outcome_with_headers(
        &owner_socket,
        lastdb_node::lastdb_uds::APP_BIND_PATH,
        &body,
        &headers,
        std::time::Duration::from_secs(2),
        "launcher directory registration",
    );
}

pub(super) fn apply_launcher_env(
    child: &mut Command,
    declares_app_bind: bool,
    launcher_session: Option<&(String, PathBuf)>,
    socket: &Path,
    bound_or_unsandboxed: bool,
) {
    child
        .env_remove("XDG_STATE_HOME")
        .env_remove("XDG_CONFIG_HOME");
    if let Some((dir_name, _)) = launcher_session {
        if bound_or_unsandboxed {
            register_launcher_dir_with_daemon(child, dir_name);
            child
                .env(ENV_LAUNCHER_SOCKET_PATH, socket)
                .env(ENV_LAUNCHER_DIR, dir_name);
        }
    } else if !declares_app_bind {
        child
            .env_remove(ENV_LAUNCHER_SOCKET_PATH)
            .env_remove(ENV_LAUNCHER_DIR);
    }
}

pub(super) fn has_launcher_socket() -> bool {
    std::env::var_os(ENV_LAUNCHER_SOCKET_PATH).is_some_and(|val| !val.is_empty())
}

pub(super) fn existing_bound_map() -> BTreeMap<String, BoundReply> {
    let Some(raw) = std::env::var_os(ENV_BOUND_APP_SOCKETS) else {
        return BTreeMap::new();
    };
    serde_json::from_slice(raw.to_string_lossy().as_bytes()).unwrap_or_default()
}

pub(super) fn lookup_bound_env(home: &Path, app_id: &str) -> Option<AppPaths> {
    if let Some(entry) = existing_bound_map().remove(app_id) {
        if app_sandbox::is_external_socket(home, &entry.socket) && entry.socket.exists() {
            let same_app = std::env::var("LASTDB_APP").as_deref() == Ok(app_id)
                || std::env::var("LASTDB_APP_ID").as_deref() == Ok(app_id);
            // A caller that declared the `dependency_data` extension may open the
            // dependency's own data folder inside its sandbox; its Seatbelt profile
            // allows the path. Otherwise the dependency gets a scratch folder.
            let shared = std::fs::read_dir(&entry.data_dir).is_ok();
            let data_dir = if !same_app && !shared && app_sandbox::caller_is_sandboxed() {
                std::env::var_os("TMPDIR")
                    .map(PathBuf::from)
                    .filter(|p| p.is_absolute())
                    .map_or_else(|| entry.data_dir, |tmp| tmp.join("bound-deps").join(app_id))
            } else {
                entry.data_dir
            };
            return Some(AppPaths {
                socket: entry.socket,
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
    let socket = PathBuf::from(std::env::var_os("LASTDB_SOCKET_PATH")?);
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
    let mut body = serde_json::json!({ "app": app });
    if let Some(database) = database {
        body["database"] = serde_json::Value::String(database.to_owned());
    }
    if let Ok(launcher_dir) = std::env::var(ENV_LAUNCHER_DIR) {
        if !launcher_dir.is_empty() {
            body["launcher_dir"] = serde_json::Value::String(launcher_dir);
        }
    }
    let caller_app = std::env::var("LASTDB_APP")
        .ok()
        .or_else(|| std::env::var("LASTDB_APP_ID").ok())
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty() && !val.contains(['\r', '\n']));
    let pid = std::process::id();
    let extra_headers = match caller_app {
        Some(caller) => format!(
            "{}: {caller}\r\n{}: {pid}\r\nContent-Type: application/json\r\n",
            lastdb_api::limits::headers::X_LASTDB_APP,
            lastdb_api::limits::headers::X_LASTDB_CONSUMER_PID
        ),
        None => format!(
            "{}: {pid}\r\nContent-Type: application/json\r\n",
            lastdb_api::limits::headers::X_LASTDB_CONSUMER_PID
        ),
    };
    let timeout =
        std::time::Duration::from_secs(lastdb_node::lastdb_uds::DEFAULT_CLI_UDS_TIMEOUT_SECS);
    let outcome = if extra_headers == "Content-Type: application/json\r\n" {
        uds_client::post_json_outcome(
            &socket,
            lastdb_api::limits::routes::V1_X_APP_BIND,
            &body,
            timeout,
            "launcher app binding",
        )
    } else {
        uds_client::post_json_outcome_with_headers(
            &socket,
            lastdb_api::limits::routes::V1_X_APP_BIND,
            &body,
            &extra_headers,
            timeout,
            "launcher app binding",
        )
    };
    match outcome {
        PostOutcome::Ok(bytes) => {
            let reply: BoundReply = serde_json::from_slice(&bytes)
                .map_err(|e| BindError::Fatal(format!("invalid launcher app binding: {e}")))?;
            Ok(AppPaths {
                socket: reply.socket,
                data_dir: reply.data_dir,
                bound: true,
            })
        }
        PostOutcome::Unavailable(msg) => Err(BindError::Unavailable(msg)),
        PostOutcome::Status {
            status: 404,
            message,
        } => Err(BindError::Unsupported(message)),
        PostOutcome::Status {
            status: 403,
            message,
        } => Err(BindError::Unregistered(message)),
        PostOutcome::Status { message, .. } | PostOutcome::Failed(message) => {
            Err(BindError::Fatal(message))
        }
    }
}

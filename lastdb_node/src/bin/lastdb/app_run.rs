//! The app launcher. An installed app that declares LastDB access starts
//! here, on a per-app capability socket outside the LastDB home. The node
//! binds the socket to that app's grant (and optional target database) and
//! serves only the schemas its grant allows. On macOS, restricted launches
//! always run inside the deny-only Seatbelt profile.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::app_registry_index::{dependency_state, launch};
use crate::app_sandbox::{self, SandboxSpec, ENV_IN_APP_SANDBOX};
use crate::uds_client::{self, PostOutcome};
use crate::AppCommand;

pub(crate) const ENV_BOUND_APP_SOCKETS: &str = "LASTDB_BOUND_APP_SOCKETS";

pub(super) fn dispatch(
    data_dir: Option<PathBuf>,
    action: AppCommand,
    database: Option<&str>,
) -> Result<(), String> {
    match action {
        AppCommand::Run {
            app_id,
            command,
            args,
        } => {
            let home = lastdb_node::host::resolve_home(data_dir)?;
            Err(run(&home, &app_id, &command, args, database))
        }
        AppCommand::Prepare { app_id, command } => {
            let database = database.ok_or("app prepare requires --db")?;
            let home = lastdb_node::host::resolve_home(data_dir)?;
            crate::app_registry_index::place_installed_schemas(
                &home,
                &app_id,
                database,
                command.as_deref(),
            )
        }
        other => crate::app_cmds::app_command(data_dir, other),
    }
}

/// When this program was started under the command name of a restricted app
/// (its command link points here), run that app and never return. `None`
/// means this is an ordinary `lastdb` call.
pub(crate) fn run_if_app_command() -> Option<String> {
    let mut args = std::env::args_os();
    let invoked = args.next()?;
    let name = Path::new(&invoked).file_name()?.to_str()?.to_owned();
    if matches!(name.as_str(), "lastdb" | "folddb") {
        return None;
    }
    let app = launch::restricted_owner(&name)?;
    let home = match lastdb_node::host::resolve_home(None) {
        Ok(home) => home,
        Err(error) => return Some(error),
    };
    Some(run(&home, &app, &name, args.collect(), None))
}

/// Start `command` of `app` restricted. Returns only the reason it could not start.
pub(crate) fn run(
    home: &Path,
    app: &str,
    command: &str,
    args: Vec<OsString>,
    database: Option<&str>,
) -> String {
    match prepare(home, app, command, database) {
        Ok(mut child) => {
            let error = child.args(args).exec();
            format!("could not start {command}: {error}")
        }
        Err(error) => error,
    }
}

fn prepare(
    home: &Path,
    app: &str,
    command: &str,
    database: Option<&str>,
) -> Result<Command, String> {
    let launch = launch::resolve(app, command)?;
    let root = crate::app_registry_index::managed::app_root(app)?;
    if launch.receipt.inactive {
        if crate::app_registry_index::managed::is_rejected_source(&root, &launch.receipt.sha) {
            return Err(format!(
                "app '{app}' was deactivated after release revocation"
            ));
        }
        return Err(format!("app '{app}' is inactive and cannot be started"));
    }
    if launch.receipt.listing.access.is_none() {
        return Err(format!(
            "app '{app}' declares no LastDB access; start {command} directly"
        ));
    }
    let app_id = launch.receipt.app_id.clone();
    let ctx = resolve_sandbox_context(home, app, &app_id, database, false)?;
    validate_app_data(&ctx.paths.data_dir)?;
    let temp = ctx.paths.data_dir.join("tmp");
    std::fs::create_dir_all(&temp)
        .map_err(|error| format!("could not create {}: {error}", temp.display()))?;
    let apps_root = crate::app_registry_index::managed::apps_root()?;
    let bound_socket = ctx.paths.bound.then_some(ctx.paths.socket.as_path());
    let spec = SandboxSpec {
        home,
        socket: bound_socket,
        apps_root: &apps_root,
        app_data: &ctx.paths.data_dir,
        extra_sockets: &ctx.extra_sockets,
        extra_writable_dirs: &ctx.extra_writable_dirs,
        install_source: None,
        step_log: None,
    };
    let (mut child, sandboxed) = app_sandbox::command(launch.program.as_os_str(), &spec)?;
    let advertised_socket = if ctx.paths.bound || !sandboxed {
        ctx.paths.socket.clone()
    } else {
        temp.join("lastdb-unavailable.sock")
    };
    child
        .env("LASTDB_SOCKET_PATH", &advertised_socket)
        .env("LASTDB_APP", &app_id)
        .env("LASTDB_APP_DATA", &ctx.paths.data_dir)
        .env("TMPDIR", &temp)
        .env_remove("LASTDB_SOCKET")
        .env_remove("FOLDDB_SOCKET_PATH");
    if let Some(bound_sockets) = &ctx.bound_sockets_env {
        child.env(ENV_BOUND_APP_SOCKETS, bound_sockets);
    }
    if sandboxed {
        child.env(ENV_IN_APP_SANDBOX, "1");
    }
    Ok(child)
}

fn validate_app_data(app_data: &Path) -> Result<(), String> {
    let data_text = app_data.to_str().ok_or_else(|| {
        format!(
            "the app data folder must be an absolute path: {}",
            app_data.display()
        )
    })?;
    if !app_data.is_absolute() {
        return Err(format!(
            "the app data folder must be an absolute path: {data_text}"
        ));
    }
    if std::fs::symlink_metadata(app_data)
        .is_ok_and(|meta| meta.file_type().is_symlink() || !meta.is_dir())
    {
        return Err("the app data folder must be a directory and not a symlink".into());
    }
    Ok(())
}

pub(crate) struct AppPaths {
    pub(crate) socket: PathBuf,
    pub(crate) data_dir: PathBuf,
    pub(crate) bound: bool,
}

pub(crate) struct AppSandboxContext {
    pub(crate) paths: AppPaths,
    pub(crate) extra_sockets: Vec<PathBuf>,
    pub(crate) extra_writable_dirs: Vec<PathBuf>,
    pub(crate) bound_sockets_env: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct BoundReply {
    socket: PathBuf,
    data_dir: PathBuf,
}

enum BindError {
    Unavailable(String),
    Unsupported(String),
    Unregistered(String),
    Fatal(String),
}

impl BindError {
    fn into_message(self) -> String {
        match self {
            Self::Unavailable(msg)
            | Self::Unsupported(msg)
            | Self::Unregistered(msg)
            | Self::Fatal(msg) => msg,
        }
    }

    fn allows_fallback(&self, allow_unregistered: bool) -> bool {
        match self {
            Self::Unavailable(_) | Self::Unsupported(_) => true,
            Self::Unregistered(_) => allow_unregistered,
            Self::Fatal(_) => false,
        }
    }
}

pub(crate) fn resolve_sandbox_context(
    home: &Path,
    app: &str,
    app_id: &str,
    database: Option<&str>,
    allow_unregistered: bool,
) -> Result<AppSandboxContext, String> {
    let paths = resolve_app_paths(home, app, app_id, database, allow_unregistered)?;
    if !paths.bound || app_sandbox::active_or_disabled() {
        return Ok(AppSandboxContext {
            paths,
            extra_sockets: Vec::new(),
            extra_writable_dirs: Vec::new(),
            bound_sockets_env: None,
        });
    }
    let mut bound_map = existing_bound_map();
    bound_map.insert(
        app_id.to_owned(),
        BoundReply {
            socket: paths.socket.clone(),
            data_dir: paths.data_dir.clone(),
        },
    );
    let mut extra_sockets = Vec::new();
    let mut extra_writable_dirs = Vec::new();
    for dep_id in dependency_state::restricted_dependency_closure(app)? {
        if dep_id == app_id {
            continue;
        }
        match try_bind(home, &dep_id, database) {
            Ok(dep_paths) => {
                std::fs::create_dir_all(dep_paths.data_dir.join("tmp")).map_err(|error| {
                    format!(
                        "could not create {}: {error}",
                        dep_paths.data_dir.join("tmp").display()
                    )
                })?;
                bound_map.insert(
                    dep_id,
                    BoundReply {
                        socket: dep_paths.socket.clone(),
                        data_dir: dep_paths.data_dir.clone(),
                    },
                );
                extra_sockets.push(dep_paths.socket);
                extra_writable_dirs.push(dep_paths.data_dir);
            }
            Err(
                BindError::Unavailable(_) | BindError::Unsupported(_) | BindError::Unregistered(_),
            ) => {}
            Err(BindError::Fatal(msg)) => return Err(msg),
        }
    }
    let bound_sockets_env = serde_json::to_string(&bound_map)
        .map_err(|error| format!("invalid bound app sockets map: {error}"))?;
    Ok(AppSandboxContext {
        paths,
        extra_sockets,
        extra_writable_dirs,
        bound_sockets_env: Some(bound_sockets_env),
    })
}

fn existing_bound_map() -> BTreeMap<String, BoundReply> {
    let Some(raw) = std::env::var_os(ENV_BOUND_APP_SOCKETS) else {
        return BTreeMap::new();
    };
    serde_json::from_slice(raw.to_string_lossy().as_bytes()).unwrap_or_default()
}

pub(crate) fn resolve_app_paths(
    home: &Path,
    app: &str,
    app_id: &str,
    database: Option<&str>,
    allow_unregistered: bool,
) -> Result<AppPaths, String> {
    if database.is_none() && app_sandbox::active_or_disabled() {
        if let Some(paths) = lookup_bound_env(home, app_id) {
            return Ok(paths);
        }
    }
    match try_bind(home, app_id, database) {
        Ok(paths) => Ok(paths),
        Err(error) if database.is_none() && error.allows_fallback(allow_unregistered) => {
            if let Some(paths) = lookup_bound_env(home, app_id) {
                return Ok(paths);
            }
            let data_dir = crate::app_registry_index::managed::app_root(app)?.join("data");
            Ok(AppPaths {
                socket: home.join(lastdb_node::lastdb_uds::APP_SOCKET_FILE_NAME),
                data_dir,
                bound: false,
            })
        }
        Err(error) => Err(error.into_message()),
    }
}

fn lookup_bound_env(home: &Path, app_id: &str) -> Option<AppPaths> {
    if let Some(entry) = existing_bound_map().remove(app_id) {
        if app_sandbox::is_external_socket(home, &entry.socket) && entry.socket.exists() {
            return Some(AppPaths {
                socket: entry.socket,
                data_dir: entry.data_dir,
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

fn try_bind(home: &Path, app: &str, database: Option<&str>) -> Result<AppPaths, BindError> {
    let socket = lastdb_node::lastdb_uds::socket_path(home);
    let body = match database {
        Some(database) => serde_json::json!({ "app": app, "database": database }),
        None => serde_json::json!({ "app": app }),
    };
    let timeout =
        std::time::Duration::from_secs(lastdb_node::lastdb_uds::DEFAULT_CLI_UDS_TIMEOUT_SECS);
    match uds_client::post_json_outcome(
        &socket,
        lastdb_node::lastdb_uds::APP_BIND_PATH,
        &body,
        timeout,
        "app database binding",
    ) {
        PostOutcome::Ok(bytes) => {
            let reply: BoundReply = serde_json::from_slice(&bytes)
                .map_err(|e| BindError::Fatal(format!("invalid app database binding: {e}")))?;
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
            status: 400,
            message,
        } if database.is_none() && message.contains("database") => {
            Err(BindError::Unsupported(message))
        }
        PostOutcome::Status {
            status: 403,
            message,
        } => Err(BindError::Unregistered(message)),
        PostOutcome::Status { message, .. } | PostOutcome::Failed(message) => {
            Err(BindError::Fatal(message))
        }
    }
}

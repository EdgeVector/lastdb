//! The app launcher. An installed app that declares LastDB access starts
//! here, on a per-app capability socket outside the LastDB home. The node
//! binds the socket to that app's grant (and optional target database) and
//! serves only the schemas its grant allows. On macOS, restricted launches
//! always run inside the deny-only Seatbelt profile.

use crate::app_registry_index::managed::ReceiptExt;
use std::ffi::OsString;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;

#[path = "app_run_bind.rs"]
mod app_run_bind;

use crate::app_registry_index::{dependency_state, launch};
use crate::app_sandbox::{self, SandboxSpec};
use crate::uds_client::{self, Client};
use crate::AppCommand;

pub(crate) const ENV_BOUND_APP_SOCKETS: &str =
    lastdb_api::LaunchEnvironment::LASTDB_BOUND_APP_SOCKETS;

/// A path as the text of an environment variable of the launch contract.
fn utf8(path: &Path) -> Result<String, String> {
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
        AppCommand::Skills { action } => crate::app_cmds::skills::run(data_dir, action),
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
    if name.eq_ignore_ascii_case("lastdb") || name.eq_ignore_ascii_case("folddb") {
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
    let (declares_app_bind, declares_databases, has_access) =
        if let Some(access) = launch.receipt.entry().access.as_ref() {
            (
                access.extensions.iter().any(|ext| ext == "app_bind"),
                access.extensions.iter().any(|ext| ext == "databases"),
                true,
            )
        } else {
            if database.is_some() {
                return Err(format!(
                    "app '{app}' declares no LastDB access and cannot bind a database"
                ));
            }
            (false, false, false)
        };
    let app_id = launch.receipt.app_id.clone();
    let ctx = if has_access {
        resolve_sandbox_context(home, app, &app_id, database, false)?
    } else {
        unbound_sandbox_context(home, app)?
    };
    validate_app_data(&ctx.paths.data_dir)?;
    let temp = ctx.paths.data_dir.join("tmp");
    std::fs::create_dir_all(&temp)
        .map_err(|error| format!("could not create {}: {error}", temp.display()))?;
    let launcher_session = if declares_app_bind && !app_sandbox::active_or_disabled() {
        Some(app_run_bind::create_launcher_dir()?)
    } else {
        None
    };
    let apps_root = crate::app_registry_index::managed::apps_root()?;
    let bound_socket = ctx.paths.bound.then_some(ctx.paths.socket.as_path());
    let spec = SandboxSpec {
        home,
        app_id: &app_id,
        socket: bound_socket,
        apps_root: &apps_root,
        app_data: &ctx.paths.data_dir,
        dependency_apps: &ctx.dependency_apps,
        dependency_data: &ctx.dependency_data,
        extra_sockets: &ctx.extra_sockets,
        launcher_socket_dir: launcher_session.as_ref().map(|(_, dir)| dir.as_path()),
        allow_app_bind_children: declares_app_bind,
        allow_sibling_manifests: declares_app_bind || declares_databases,
        allow_agent_skill_discovery: launch.receipt.trust.starts_with("pinned:")
            && crate::origin_app::is_first_party_registry_receipt(&launch.receipt),
        install_source: None,
        step_log: None,
    };
    let (mut child, sandboxed) = app_sandbox::command(launch.program.as_os_str(), &spec)?;
    let can_advertise =
        has_access && (ctx.paths.bound || app_sandbox::allow_home_app_socket_fallback());
    let advertised_socket = if can_advertise {
        ctx.paths.socket.clone()
    } else {
        temp.join("lastdb-unavailable.sock")
    };
    // The launch contract: the child gets exactly the variables of this value.
    let mut environment = lastdb_api::LaunchEnvironment {
        lastdb_home: utf8(home)?,
        lastdb_socket_path: utf8(&advertised_socket)?,
        lastdb_app: app_id.clone(),
        lastdb_app_data: utf8(&ctx.paths.data_dir)?,
        tmpdir: utf8(&temp)?,
        lastdb_launcher_socket_path: None,
        lastdb_launcher_dir: None,
        lastdb_bound_app_sockets: ctx.bound_sockets_env.clone(),
        lastdb_in_app_sandbox: sandboxed.then(|| "1".to_owned()),
    };
    set_environment(&mut child, &environment);
    child.env_remove("LASTDB_SOCKET");
    if let Some(dir_name) = app_run_bind::apply_launcher_env(
        &mut child,
        declares_app_bind,
        launcher_session.as_ref(),
        can_advertise,
    ) {
        environment.lastdb_launcher_socket_path = Some(utf8(&ctx.paths.socket)?);
        environment.lastdb_launcher_dir = Some(dir_name.to_owned());
        set_environment(&mut child, &environment);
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
    pub(crate) dependency_apps: Vec<String>,
    pub(crate) dependency_data: Vec<PathBuf>,
    pub(crate) extra_sockets: Vec<PathBuf>,
    pub(crate) bound_sockets_env: Option<String>,
}

/// One entry of `LASTDB_BOUND_APP_SOCKETS` (app id to its bound socket and data folder): the
/// reply of `/api/apps/bind`, passed on to the child.
pub(super) type BoundReply = lastdb_api::AppBindReply;

fn bound_reply(socket: &Path, data_dir: &Path) -> BoundReply {
    BoundReply {
        socket: socket.to_string_lossy().into_owned(),
        data_dir: data_dir.to_string_lossy().into_owned(),
    }
}

pub(super) enum BindError {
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
            dependency_apps: Vec::new(),
            dependency_data: Vec::new(),
            extra_sockets: Vec::new(),
            bound_sockets_env: None,
        });
    }
    let mut bound_map = app_run_bind::existing_bound_map();
    bound_map.insert(
        app_id.to_owned(),
        bound_reply(&paths.socket, &paths.data_dir),
    );
    let mut dependency_apps = Vec::new();
    let mut dependency_data = Vec::new();
    let mut extra_sockets = Vec::new();
    for dep_id in dependency_state::restricted_dependency_closure(app)? {
        if dep_id == app_id {
            continue;
        }
        dependency_apps.push(dep_id.clone());
        match try_bind(home, &dep_id, database) {
            Ok(dep_paths) => {
                dependency_data.push(dep_paths.data_dir.clone());
                bound_map.insert(dep_id, bound_reply(&dep_paths.socket, &dep_paths.data_dir));
                extra_sockets.push(dep_paths.socket);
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
        dependency_apps,
        dependency_data,
        extra_sockets,
        bound_sockets_env: Some(bound_sockets_env),
    })
}

pub(crate) fn unbound_sandbox_context(
    _home: &Path,
    app: &str,
) -> Result<AppSandboxContext, String> {
    Ok(AppSandboxContext {
        paths: unbound_paths(app)?,
        dependency_apps: Vec::new(),
        dependency_data: Vec::new(),
        extra_sockets: Vec::new(),
        bound_sockets_env: None,
    })
}

fn unbound_paths(app: &str) -> Result<AppPaths, String> {
    let data_dir = crate::app_registry_index::managed::app_root(app)?.join("data");
    Ok(AppPaths {
        socket: data_dir.join("tmp").join("lastdb-unavailable.sock"),
        data_dir,
        bound: false,
    })
}

pub(crate) fn resolve_app_paths(
    home: &Path,
    app: &str,
    app_id: &str,
    database: Option<&str>,
    allow_unregistered: bool,
) -> Result<AppPaths, String> {
    if database.is_none() && app_sandbox::active_or_disabled() {
        if let Some(paths) = app_run_bind::lookup_bound_env(home, app_id) {
            return Ok(paths);
        }
    }
    match try_bind(home, app_id, database) {
        Ok(paths) => Ok(paths),
        Err(error) if database.is_none() && error.allows_fallback(allow_unregistered) => {
            if let Some(paths) = app_run_bind::lookup_bound_env(home, app_id) {
                return Ok(paths);
            }
            unbound_paths(app)
        }
        Err(error) => Err(error.into_message()),
    }
}

fn try_bind(home: &Path, app: &str, database: Option<&str>) -> Result<AppPaths, BindError> {
    if app_sandbox::active_or_disabled() && app_run_bind::has_launcher_socket() {
        return app_run_bind::try_bind_via_launcher(app, database);
    }
    let client = Client::owner(home)
        .timeout(std::time::Duration::from_secs(
            lastdb_node::lastdb_uds::DEFAULT_CLI_UDS_TIMEOUT_SECS,
        ))
        .header(
            lastdb_api::limits::headers::X_LASTDB_CONSUMER_PID,
            std::process::id().to_string(),
        );
    if !client.reachable() {
        if app_run_bind::has_launcher_socket() {
            return app_run_bind::try_bind_via_launcher(app, database);
        }
        return Err(BindError::Unavailable(format!(
            "app database binding: no daemon answers at {}",
            client.socket().display()
        )));
    }
    let request = lastdb_api::AppBindRequest {
        app: app.to_owned(),
        database: database.map(str::to_owned),
    };
    let reply = client
        .call::<lastdb_api::route::AppsBindRoute>(&request)
        .map_err(|error| bind_error(&error, database.is_none()))?;
    Ok(AppPaths {
        socket: PathBuf::from(reply.socket),
        data_dir: PathBuf::from(reply.data_dir),
        bound: true,
    })
}

/// The kind of a bind refusal: a missing route, an app with no grant, or a failure.
pub(super) fn bind_error(error: &lastdb_api::Error, unscoped: bool) -> BindError {
    use lastdb_api::ErrorCode;
    let message = uds_client::describe(error);
    match error.code {
        ErrorCode::NotFound => BindError::Unsupported(message),
        ErrorCode::InvalidRequest if unscoped && error.message.contains("database") => {
            BindError::Unsupported(message)
        }
        ErrorCode::PermissionDenied => BindError::Unregistered(message),
        _ => BindError::Fatal(message),
    }
}

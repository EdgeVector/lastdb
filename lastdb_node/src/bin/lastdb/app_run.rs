//! The app launcher. An installed app that declares LastDB access starts
//! here, on the app socket. The node serves it the schemas its grant allows,
//! which keeps the record of which app uses which schema true. The grant was
//! stored when this version was activated. An explicit database asks the node
//! for a socket bound to that database. This is not an OS sandbox.

use serde::Deserialize;
use std::ffi::OsString;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::app_registry_index::launch;
use crate::AppCommand;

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
    if launch.receipt.listing.access.is_none() {
        return Err(format!(
            "app '{app}' declares no LastDB access; start {command} directly"
        ));
    }
    // Install registers this id, and the node echoes the id it was sent.
    let app_id = launch.receipt.app_id.clone();
    let AppPaths {
        socket,
        data_dir: app_data,
    } = match database {
        Some(database) => bound_paths(home, &app_id, database)?,
        None => AppPaths {
            socket: home.join(lastdb_node::lastdb_uds::APP_SOCKET_FILE_NAME),
            data_dir: crate::app_registry_index::managed::app_root(app)?.join("data"),
        },
    };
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
    if std::fs::symlink_metadata(&app_data)
        .is_ok_and(|meta| meta.file_type().is_symlink() || !meta.is_dir())
    {
        return Err("the app data folder must be a directory and not a symlink".into());
    }
    let temp = app_data.join("tmp");
    std::fs::create_dir_all(&temp)
        .map_err(|error| format!("could not create {}: {error}", temp.display()))?;
    let mut child = Command::new(&launch.program);
    child
        .env("LASTDB_SOCKET_PATH", &socket)
        .env("LASTDB_APP", &app_id)
        .env("LASTDB_APP_DATA", &app_data)
        .env("TMPDIR", &temp)
        .env_remove("FOLDDB_SOCKET_PATH");
    Ok(child)
}

#[derive(Deserialize)]
struct AppPaths {
    socket: PathBuf,
    data_dir: PathBuf,
}

fn bound_paths(home: &Path, app: &str, database: &str) -> Result<AppPaths, String> {
    let socket = lastdb_node::lastdb_uds::socket_path(home);
    let body = serde_json::json!({ "app": app, "database": database });
    let reply = crate::post_json_with_timeout(
        &socket,
        lastdb_node::lastdb_uds::APP_BIND_PATH,
        &body,
        std::time::Duration::from_secs(lastdb_node::lastdb_uds::DEFAULT_CLI_UDS_TIMEOUT_SECS),
    )?;
    let value = crate::parse_json_or_error(&reply, "app database binding")?;
    serde_json::from_value(value).map_err(|e| format!("invalid app database binding: {e}"))
}

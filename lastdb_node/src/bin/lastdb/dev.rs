//! The developer tools ship inside the signed CLI and use Python's standard library.
use std::ffi::OsString;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};

#[derive(Debug, clap::Args)]
pub(super) struct InstallArgs {
    pub(super) dir: PathBuf,
    #[arg(long, hide = true)]
    pub(super) check_phase: Option<CheckPhase>,
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub(super) enum CheckPhase {
    Prepare,
    Install,
}

const SCRIPT: &str = concat!(
    include_str!("../../../../scripts/dev/processes.py"),
    "\n",
    include_str!("../../../../scripts/dev/session.py"),
    "\nSTARTER_SKILL = r'''",
    include_str!("../../../../scripts/dev/starter-skill.md"),
    "'''\n",
    include_str!("../../../../scripts/dev/scaffold.py"),
    "\n",
    include_str!("../../../../scripts/dev/check.py"),
    "\n",
    include_str!("../../../../scripts/dev/cli.py"),
);

pub(super) fn run(home: Option<&Path>, args: Vec<OsString>) -> Result<(), String> {
    if let Some(home) = home {
        // The embedded session driver uses the same typed client as the CLI.
        if std::env::var("LASTDB_DEV_ACTIVE").as_deref() == Ok("1")
            && std::env::var_os("LASTDB_HOME").as_deref() == Some(home.as_os_str())
        {
            let client =
                crate::uds_client::Client::owner(home).timeout(std::time::Duration::from_secs(4));
            match args.as_slice() {
                [verb] if verb == "__ready" => {
                    let version = client
                        .get::<lastdb_api::route::VersionRoute>()
                        .map_err(|e| crate::uds_client::describe(&e))?;
                    if !version.ok
                        || version.api_version != lastdb_api::API_VERSION
                        || version.app_api_version != lastdb_api::APP_API_VERSION
                    {
                        return Err("developer node is not ready for this CLI".into());
                    }
                    return Ok(());
                }
                [verb, app] if verb == "__bind" => {
                    let request = lastdb_api::AppBindRequest {
                        app: app.to_str().ok_or("invalid app id")?.to_owned(),
                        database: None,
                    };
                    let bound = client
                        .call::<lastdb_api::route::AppsBindRoute>(&request)
                        .map_err(|e| crate::uds_client::describe(&e))?;
                    print!("{}", bound.socket);
                    return Ok(());
                }
                _ => {}
            }
        }
        return Err("dev owns its node homes; select a session with --session".into());
    }
    let cli = std::env::current_exe().map_err(|error| error.to_string())?;
    let error = std::process::Command::new("python3")
        .args(["-I", "-c", SCRIPT])
        .arg(cli)
        .args(args)
        .exec();
    Err(format!(
        "cannot launch the developer tools with python3: {error}"
    ))
}

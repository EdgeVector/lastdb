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
    if home.is_some() {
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

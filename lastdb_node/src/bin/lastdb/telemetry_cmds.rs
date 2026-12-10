//! Opt-in Sentry crash and error telemetry toggle (`lastdb telemetry on|off|status`).

use clap::Subcommand;
use observability::{user_telemetry_opted_in, USER_TELEMETRY_ENV, USER_TELEMETRY_OPT_IN_FILE};
use serde_json::json;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write as _;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

#[derive(Subcommand, Debug)]
pub(crate) enum TelemetryCommand {
    /// Opt this LastDB home in to privacy-scrubbed crash and error reporting (Sentry).
    On,
    /// Opt this LastDB home out of crash and error reporting.
    Off,
    /// Show whether crash and error reporting is currently enabled for this home.
    Status {
        #[arg(long)]
        json: bool,
    },
}

pub(crate) fn run(data_dir: Option<PathBuf>, cmd: &TelemetryCommand) -> Result<(), String> {
    let home = lastdb_node::host::resolve_home(data_dir)?;
    match *cmd {
        TelemetryCommand::On => enable(&home),
        TelemetryCommand::Off => disable(&home),
        TelemetryCommand::Status { json } => status(&home, json),
    }
}

fn opt_in_path(home: &Path) -> PathBuf {
    home.join(USER_TELEMETRY_OPT_IN_FILE)
}

fn enable(home: &Path) -> Result<(), String> {
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(home)
        .map_err(|e| format!("cannot create home directory {}: {e}", home.display()))?;
    let path = opt_in_path(home);
    if let Ok(meta) = fs::symlink_metadata(&path) {
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(format!(
                "refusing to write telemetry opt-in over non-regular path {}",
                path.display()
            ));
        }
    } else {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
        f.write_all(b"1\n")
            .and_then(|()| f.sync_all())
            .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    println!(
        "Telemetry enabled for {} ({}).",
        home.display(),
        path.display()
    );
    println!(
        "Crash and error reports are scrubbed of user records, keys, queries, paths, and tokens."
    );
    if let Ok(raw) = std::env::var(USER_TELEMETRY_ENV) {
        if !user_telemetry_opted_in(Some(home)) {
            println!(
                "Note: {USER_TELEMETRY_ENV}={raw} currently overrides the home setting to off."
            );
        }
    }
    println!(
        "Restart LastDB ('lastdb service restart') for the running daemon to apply this change."
    );
    Ok(())
}

fn disable(home: &Path) -> Result<(), String> {
    let path = opt_in_path(home);
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("cannot remove {}: {e}", path.display())),
    }
    println!("Telemetry disabled for {}.", home.display());
    if let Ok(raw) = std::env::var(USER_TELEMETRY_ENV) {
        if user_telemetry_opted_in(Some(home)) {
            println!("Note: {USER_TELEMETRY_ENV}={raw} is still set in your environment and overrides the home setting.");
        }
    }
    println!(
        "Restart LastDB ('lastdb service restart') for the running daemon to apply this change."
    );
    Ok(())
}

fn recognized_telemetry_env(raw: &str) -> bool {
    let trimmed = raw.trim();
    trimmed.eq_ignore_ascii_case("1")
        || trimmed.eq_ignore_ascii_case("true")
        || trimmed.eq_ignore_ascii_case("yes")
        || trimmed.eq_ignore_ascii_case("on")
        || trimmed.eq_ignore_ascii_case("0")
        || trimmed.eq_ignore_ascii_case("false")
        || trimmed.eq_ignore_ascii_case("no")
        || trimmed.eq_ignore_ascii_case("off")
}

fn status(home: &Path, json_out: bool) -> Result<(), String> {
    let enabled = user_telemetry_opted_in(Some(home));
    let path = opt_in_path(home);
    let file_present = fs::symlink_metadata(&path).is_ok_and(|m| m.is_file());
    let env_val = std::env::var(USER_TELEMETRY_ENV).ok();
    let env_recognized = env_val.as_deref().is_some_and(recognized_telemetry_env);
    let source = if observability::do_not_track_set() {
        "do_not_track"
    } else if env_recognized {
        "env"
    } else if file_present {
        "home_file"
    } else {
        "default"
    };
    if json_out {
        println!(
            "{}",
            json!({
                "enabled": enabled,
                "source": source,
                "opt_in_file": path.display().to_string(),
                "opt_in_file_present": file_present,
                "env_var": USER_TELEMETRY_ENV,
                "env_set": env_val.is_some(),
            })
        );
    } else {
        let state = if enabled { "on" } else { "off" };
        println!("Telemetry: {state} (source: {source}, opt-in only)");
        println!("Home file: {}", path.display());
        println!("Reports contain scrubbed crash/error metadata only (no records, keys, queries, or tokens).");
    }
    Ok(())
}

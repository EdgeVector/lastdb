//! `lastdb telemetry`: the opt-in Sentry crash report toggle (`on|off|status`) and the
//! anonymous usage count switch (`usage on|off`, `reset-id`).

use clap::Subcommand;
use observability::{user_telemetry_opted_in, USER_TELEMETRY_ENV, USER_TELEMETRY_OPT_IN_FILE};
use serde::Serialize;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write as _;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use usage_events::{PropValue, UsageEvent};

#[derive(Subcommand, Debug)]
pub(crate) enum TelemetryCommand {
    /// Opt this LastDB home in to privacy-scrubbed crash and error reporting (Sentry).
    On,
    /// Opt this LastDB home out of crash and error reporting.
    Off,
    /// Show whether crash and error reporting and anonymous usage counts are enabled.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Turn anonymous usage counts on or off for this home. They are on by default.
    #[command(subcommand)]
    Usage(UsageSwitch),
    /// Make a new random install id for anonymous usage counts.
    ResetId,
    /// Check a usage event body on stdin against the allowlist. Hidden: the CI proof uses it.
    #[command(hide = true)]
    CheckBody,
    /// Send one usage event for the developer tools. Hidden: `lastdb dev` calls it.
    #[command(hide = true)]
    Emit {
        event: String,
        /// `key=value`; `true` and `false` are booleans.
        #[arg(long = "prop", value_name = "KEY=VALUE")]
        props: Vec<String>,
    },
}

/// `lastdb telemetry status --json`.
#[derive(Serialize)]
struct TelemetryStatusJson<'a> {
    enabled: bool,
    source: &'a str,
    opt_in_file: String,
    opt_in_file_present: bool,
    env_var: &'a str,
    env_set: bool,
    usage: UsageStatusJson<'a>,
}

/// The `usage` object of [`TelemetryStatusJson`]. `install_id` is null until one is made.
#[derive(Serialize)]
struct UsageStatusJson<'a> {
    enabled: bool,
    source: &'a str,
    install_id: Option<&'a str>,
}

#[derive(Subcommand, Debug)]
pub(crate) enum UsageSwitch {
    /// Turn the anonymous usage counts on.
    On,
    /// Turn the anonymous usage counts off.
    Off,
}

pub(crate) fn run(data_dir: Option<PathBuf>, cmd: &TelemetryCommand) -> Result<(), String> {
    let home = lastdb_node::host::resolve_home(data_dir)?;
    match cmd {
        TelemetryCommand::On => enable(&home),
        TelemetryCommand::Off => disable(&home),
        TelemetryCommand::Status { json } => status(&home, *json),
        TelemetryCommand::Usage(UsageSwitch::On) => usage_switch(&home, true),
        TelemetryCommand::Usage(UsageSwitch::Off) => usage_switch(&home, false),
        TelemetryCommand::ResetId => {
            println!(
                "New install id: {}",
                lastdb_node::usage::reset_install_id(&home)?
            );
            Ok(())
        }
        TelemetryCommand::CheckBody => {
            let body: UsageEvent = serde_json::from_reader(std::io::stdin())
                .map_err(|e| format!("rejected: not a usage body: {e}"))?;
            usage_events::validate(&body).map_err(|e| format!("rejected: {e}"))
        }
        TelemetryCommand::Emit { event, props } => {
            emit(&home, event, props);
            Ok(())
        }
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
    let usage = lastdb_node::usage::resolve(home);
    let install_id = lastdb_node::usage::read_install_id(home);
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
        let out = TelemetryStatusJson {
            enabled,
            source,
            opt_in_file: path.display().to_string(),
            opt_in_file_present: file_present,
            env_var: USER_TELEMETRY_ENV,
            env_set: env_val.is_some(),
            usage: UsageStatusJson {
                enabled: usage.enabled,
                source: usage.source,
                install_id: install_id.as_deref(),
            },
        };
        println!("{}", serde_json::to_string(&out).unwrap_or_default());
    } else {
        let state = if enabled { "on" } else { "off" };
        println!("Telemetry: {state} (source: {source}, opt-in only)");
        println!("Home file: {}", path.display());
        println!("Reports contain scrubbed crash/error metadata only (no records, keys, queries, or tokens).");
        println!(
            "Usage counts: {} (source: {})",
            if usage.enabled { "on" } else { "off" },
            usage.source
        );
        println!(
            "Install id: {}",
            install_id
                .as_deref()
                .unwrap_or("none yet (made on first use)")
        );
        println!("Turn usage counts off: lastdb telemetry usage off, LASTDB_TELEMETRY=off or DO_NOT_TRACK=1.");
    }
    Ok(())
}

fn usage_switch(home: &Path, on: bool) -> Result<(), String> {
    lastdb_node::usage::set_enabled(home, on)?;
    println!(
        "Anonymous usage counts are {} for {}.",
        if on { "on" } else { "off" },
        home.display()
    );
    let state = lastdb_node::usage::resolve(home);
    if on != state.enabled {
        println!(
            "Note: {} still turns them {}.",
            state.source,
            if state.enabled { "on" } else { "off" }
        );
    }
    Ok(())
}

/// Hidden. Never fails and prints nothing: the caller is a developer tool.
fn emit(home: &Path, event: &str, raw: &[String]) {
    let props: Vec<(&str, PropValue)> = raw
        .iter()
        .filter_map(|p| p.split_once('='))
        .map(|(k, v)| match v {
            "true" => (k, PropValue::Bool(true)),
            "false" => (k, PropValue::Bool(false)),
            _ => (k, PropValue::from(v)),
        })
        .collect();
    lastdb_node::usage::emit_creating_home(home, event, &props);
}

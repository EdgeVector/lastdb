//! Anonymous usage counts (docs/privacy.md, "Anonymous usage counts").
//!
//! One place for `lastdb` and `lastdbd`: whether the ping is on, the install id,
//! and a fire-and-forget send. Every event is built through the `usage_events`
//! allowlist crate. A send never blocks a command beyond [`SEND_TIMEOUT`], never
//! fails it, never retries and never logs at warn or above.

mod daily;
mod scope;
mod send;

use crate::profile::endpoints::Environment;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write as _;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;
use usage_events::PropValue;

pub use daily::{daily_active, mark_today, spawn_daily_loop};
pub use send::finish;

/// Total time one event may take, connect to answer.
pub const SEND_TIMEOUT: Duration = Duration::from_secs(2);

/// Directory of the usage state inside a home.
pub const DIR: &str = "telemetry";
const ID_FILE: &str = "install-id";
const OFF_FILE: &str = "usage-off";
const DEV_FILE: &str = "dev-only";

/// Whether usage events are on, and the setting that decided it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct State {
    pub enabled: bool,
    pub source: &'static str,
}

fn dir(home: &Path) -> PathBuf {
    home.join(DIR)
}

fn is_off_word(raw: &str) -> bool {
    ["0", "false", "no", "off"]
        .iter()
        .any(|w| raw.trim().eq_ignore_ascii_case(w))
}

/// Resolve the state: `CI`, `DO_NOT_TRACK`, `LASTDB_TELEMETRY=off`, the home
/// opt-out marker, and eligibility of the home itself.
#[must_use]
pub fn resolve(home: &Path) -> State {
    match eligible_environment(home) {
        Ok(_) => State {
            enabled: true,
            source: "default",
        },
        Err(source) => State {
            enabled: false,
            source,
        },
    }
}

fn opt_out() -> Option<&'static str> {
    if std::env::var("CI").is_ok_and(|v| !v.is_empty()) || scope::hosted_job() {
        return Some("ci");
    }
    if observability::do_not_track_set() {
        return Some("do_not_track");
    }
    if std::env::var(observability::USER_TELEMETRY_ENV).is_ok_and(|v| is_off_word(&v)) {
        return Some("env");
    }
    None
}

// A skipped event must leave the daily marker available to a later eligible
// command. Resolve the destination before setup or daily_active can mark today.
fn eligible_environment(home: &Path) -> Result<Environment, &'static str> {
    if let Some(source) = opt_out() {
        return Err(source);
    }
    if fs::symlink_metadata(dir(home).join(OFF_FILE)).is_ok_and(|m| m.is_file()) {
        return Err("home_file");
    }
    if let Some(source) = scope::exclusion(home) {
        return Err(source);
    }
    let selected = environment(home).ok_or("unknown_environment")?;
    if selected == Environment::Prod && dir(home).join(DEV_FILE).exists() {
        return Err("dev_home");
    }
    Ok(selected)
}

fn private_dir(home: &Path) -> Result<PathBuf, String> {
    let d = dir(home);
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&d)
        .map_err(|e| format!("cannot create {}: {e}", d.display()))?;
    Ok(d)
}

fn write_private(path: &Path, text: &str) -> Result<(), String> {
    let _ = fs::remove_file(path);
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    f.write_all(text.as_bytes())
        .map_err(|e| format!("cannot write {}: {e}", path.display()))
}

/// Turn usage events on or off for this home (`lastdb telemetry usage on|off`).
///
/// # Errors
/// Returns the file error when the marker cannot be written or removed.
pub fn set_enabled(home: &Path, on: bool) -> Result<(), String> {
    if on {
        // The directory stays as the record that the user chose, so a later `CI` or
        // `DO_NOT_TRACK` in some command's environment does not turn it off again.
        private_dir(home)?;
        for name in [OFF_FILE, DEV_FILE] {
            if let Err(e) = fs::remove_file(dir(home).join(name)) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    return Err(e.to_string());
                }
            }
        }
        Ok(())
    } else {
        write_private(&private_dir(home)?.join(OFF_FILE), "1\n")
    }
}

/// The service starts without the setup shell's environment. Remember a
/// new DEV setup without changing the setting of any existing installation.
pub fn record_setup_scope(home: &Path) {
    if send::local_capture() || dir(home).exists() {
        return;
    }
    let state = resolve(home);
    if matches!(
        state.source,
        "temporary_home" | "isolated_copy" | "dev_session" | "relay_override"
    ) {
        let _ = set_enabled(home, false);
    } else if state.enabled && environment(home) == Some(Environment::Dev) {
        if let Ok(d) = private_dir(home) {
            let _ = write_private(&d.join(DEV_FILE), "1\n");
        }
    }
}

/// Make an opt-out in the environment (`CI`, `DO_NOT_TRACK`, `LASTDB_TELEMETRY=off`) last
/// for the home. The daemon and the update job run from a service manager and never see
/// that environment, so the home carries the choice. The daemon never writes it (a daemon
/// start must not change a stopped home); it honors what a command recorded. It is recorded once, when the home has
/// no telemetry directory yet; after that the home's own setting (`lastdb telemetry usage
/// on|off`) decides. A home that does not exist is made only when `create` is set.
pub fn record_env_opt_out(home: &Path, create: bool) {
    if opt_out().is_none() {
        return;
    }
    if dir(home).exists() || !(home.is_dir() || (create && private_home(home))) {
        return;
    }
    let _ = set_enabled(home, false);
}

fn valid_id(text: &str) -> Option<String> {
    let id = text.trim();
    usage_events::is_uuid_v4(id).then(|| id.to_owned())
}

/// The install id, if one exists. Read-only.
#[must_use]
pub fn read_install_id(home: &Path) -> Option<String> {
    valid_id(&fs::read_to_string(dir(home).join(ID_FILE)).ok()?)
}

/// The install id. A random UUID v4 is created on first use. Never derived from
/// a key, name, host or path.
///
/// # Errors
/// Returns the file error when the id cannot be stored.
pub fn install_id(home: &Path) -> Result<String, String> {
    if let Some(id) = read_install_id(home) {
        return Ok(id);
    }
    let id = uuid::Uuid::new_v4().to_string();
    write_private(&private_dir(home)?.join(ID_FILE), &format!("{id}\n"))?;
    Ok(id)
}

/// Make a new install id (`lastdb telemetry reset-id`) and return it.
///
/// # Errors
/// Returns the file error when the id cannot be stored.
pub fn reset_install_id(home: &Path) -> Result<String, String> {
    let id = uuid::Uuid::new_v4().to_string();
    write_private(&private_dir(home)?.join(ID_FILE), &format!("{id}\n"))?;
    Ok(id)
}

static ENV_HINT: OnceLock<Environment> = OnceLock::new();

/// Reads the Cloud environment from a home's saved credentials. The cloud layer
/// installs this; usage stays below that layer and does not call it directly.
static CREDS_ENV: OnceLock<fn(&Path) -> Option<Environment>> = OnceLock::new();

/// Name the LastDB Cloud environment this process's events belong to. The first call wins.
/// The CLI passes `--env`/`--dev` first, then the home's saved Cloud credentials.
pub fn hint_environment(env: Environment) {
    let _ = ENV_HINT.set(env);
}

/// Install how a home's saved Cloud credentials name an environment.
/// The cloud layer calls this before events are sent. A second call is ignored.
/// Without it, events use `LASTDB_ENV`, the command hint, the pinned home, or prod.
pub fn set_credentials_env_resolver(resolver: fn(&Path) -> Option<Environment>) {
    let _ = CREDS_ENV.set(resolver);
}

/// Do not guess production when the command, process and home disagree or
/// when we cannot verify the saved environment. Offline installs with no
/// credentials still use the production default.
fn environment(home: &Path) -> Option<Environment> {
    let mut selected = Environment::from_env_or_pinned();
    let saved = CREDS_ENV.get().and_then(|resolve| resolve(home));
    if saved.is_none()
        && home
            .join(disk_format::layout::CLOUD_CREDENTIALS_FILE)
            .try_exists()
            .ok()?
    {
        return None;
    }
    for env in [ENV_HINT.get().copied(), saved].into_iter().flatten() {
        if selected.is_some_and(|current| current != env) {
            return None;
        }
        selected = Some(env);
    }
    Some(selected.unwrap_or(Environment::Prod))
}

/// Send one event, only when usage is on and the home exists. Returns at once.
/// Call [`finish`] before the process exits.
pub fn emit(home: &Path, event: &str, props: &[(&str, PropValue)]) {
    if !home.is_dir() {
        return;
    }
    let Ok(env) = eligible_environment(home) else {
        return;
    };
    let Ok(id) = install_id(home) else {
        return;
    };
    send::spawn(env, id, event.to_owned(), props_owned(props));
}

/// The anonymous link LastDB Cloud needs to send `cloud_subscription_active` with this home's
/// install id. `None` when usage counts are off or the home has no id and cannot make one.
#[must_use]
pub fn checkout_link(home: &Path) -> Option<lastdb_cloud_api::auth::UsageLink> {
    if !home.is_dir() || send::local_capture() {
        return None;
    }
    eligible_environment(home).ok()?;
    Some(send::link(install_id(home).ok()?))
}

/// Setup may report its start before the home directory exists.
pub fn emit_creating_home(home: &Path, event: &str, props: &[(&str, PropValue)]) {
    if resolve(home).enabled && private_home(home) {
        emit(home, event, props);
    }
}

fn private_home(home: &Path) -> bool {
    home.is_dir()
        || DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(home)
            .is_ok()
}

fn props_owned(props: &[(&str, PropValue)]) -> Vec<(String, PropValue)> {
    props
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect()
}

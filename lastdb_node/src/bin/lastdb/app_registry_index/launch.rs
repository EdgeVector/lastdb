//! What the app launcher needs from an install: the receipt, the program
//! behind a command, and which restricted app owns a command name.

use std::path::PathBuf;

use super::managed::{self, InstallReceipt};
use super::managed_manifest::{InstallPlan, InstallPlanExt as _};
use super::{str_err, valid_app_id};

/// One command of one installed app.
pub struct Launch {
    pub receipt: InstallReceipt,
    /// The program the command runs, inside the active version.
    pub program: PathBuf,
}

/// The installed app `app` and the program behind its command `command`.
pub fn resolve(app: &str, command: &str) -> Result<Launch, String> {
    let root = managed::app_root(app)?;
    let current = std::fs::canonicalize(root.join("current")).map_err(str_err)?;
    let receipt = managed::receipt(&current)
        .map_err(|error| format!("app '{app}' is not installed: {error}"))?;
    // The MCP parent authorized a specific release. Recheck in the
    // launcher after resolving current, before binding the app socket.
    if let Some(expected) = std::env::var_os("LASTDB_MCP_EXPECTED_APP") {
        let pin = format!("{}@{}", receipt.app_id, receipt.sha);
        if expected != std::ffi::OsStr::new(&pin) || receipt.app_id != app || !receipt.is_pinned() {
            return Err("App changed during MCP launch".into());
        }
    }
    let source = current.join("source");
    let plan = InstallPlan::load(&source, app)?;
    let link = plan
        .links
        .iter()
        .find(|link| link.command.eq_ignore_ascii_case(command))
        .ok_or_else(|| format!("app '{app}' has no command '{command}'"))?;
    let program = std::fs::canonicalize(source.join(&link.source)).map_err(str_err)?;
    Ok(Launch { receipt, program })
}

/// The installed app that owns the command name `command` (matched case-insensitively
/// for macOS APFS). Two installed apps listing one name is ambiguous: nothing is started.
pub fn restricted_owner(command: &str) -> Option<String> {
    let apps = managed::apps_root().ok()?;
    let candidates: Vec<String> = match std::fs::read_dir(&apps) {
        Ok(entries) => entries
            .flatten()
            .filter_map(|e| e.file_name().into_string().ok())
            .collect(),
        Err(_) => env_candidate_apps(),
    };
    let mut owner = None;
    for app in candidates {
        if !valid_app_id(&app) {
            continue;
        }
        let current = apps.join(&app).join("current");
        if managed::receipt(&current).is_err() {
            continue;
        }
        let Ok(plan) = InstallPlan::load(&current.join("source"), &app) else {
            continue;
        };
        if !plan
            .links
            .iter()
            .any(|link| link.command.eq_ignore_ascii_case(command))
        {
            continue;
        }
        if owner.is_some() {
            return None;
        }
        owner = Some(app);
    }
    owner
}

fn env_candidate_apps() -> Vec<String> {
    let mut names = std::collections::BTreeSet::new();
    for key in ["LASTDB_APP", "LASTDB_APP_ID"] {
        if let Ok(val) = std::env::var(key) {
            if !val.is_empty() {
                names.insert(val);
            }
        }
    }
    if let Some(raw) = std::env::var_os(crate::app_run::ENV_BOUND_APP_SOCKETS) {
        if let Ok(map) = serde_json::from_slice::<
            std::collections::BTreeMap<String, serde::de::IgnoredAny>,
        >(raw.to_string_lossy().as_bytes())
        {
            names.extend(map.into_keys());
        }
    }
    names.into_iter().collect()
}

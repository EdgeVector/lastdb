//! Changes to an existing job file: the backup, the rewrite for `service adopt`, and the
//! restore. A rewrite that fails part way puts the backup back, so the job never names a
//! program that a rollback removes.

use std::path::Path;

use super::service::{ctl, definition_path, is_mac, plist_buddy, SYSTEMCTL};

/// Save the job file to `backup` before [`rewrite_definition`] changes it.
pub(super) fn backup_definition(label: &str, backup: &Path) -> Result<(), String> {
    let path = definition_path(label)?;
    let old = std::fs::read(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    super::state::atomic_write(backup, &old, 0o600)
}

/// Rewrite an existing job to run `<home>/current/lastdbd`. Everything else in the job
/// stays. [`backup_definition`] saved the old file first; on any failure the job file is
/// put back from it, so a half-done rewrite never stays.
pub(super) fn rewrite_definition(
    label: &str,
    home: &Path,
    stop_secs: u64,
    backup: &Path,
) -> Result<(), String> {
    let Err(e) = edit_definition(label, home, stop_secs) else {
        return Ok(());
    };
    match restore_definition(label, backup) {
        Ok(()) => Err(format!("{e}; the job file was put back")),
        Err(r) => Err(format!("{e}; putting the job file back failed too: {r}")),
    }
}

fn plist_buddy_string(value: &str) -> Result<String, String> {
    if value.contains(['\n', '\r', '\0']) {
        return Err("service program path cannot contain control characters".into());
    }
    let escaped = value.replace('\\', "\\\\").replace('"', "\\\"");
    Ok(format!("\"{escaped}\""))
}

fn edit_definition(label: &str, home: &Path, stop_secs: u64) -> Result<(), String> {
    let path = definition_path(label)?;
    let program = format!("{}/current/lastdbd", home.display());
    if is_mac() {
        let quoted = plist_buddy_string(&program)?;
        let set = plist_buddy(&path, &format!("Set :ProgramArguments:0 {quoted}"))?;
        if !set.ok {
            return Err(format!(
                "cannot rewrite {}: {}",
                path.display(),
                set.stderr.trim()
            ));
        }
        // launchd grants a user agent at most this long, so the file says what it honours.
        let timeout = (stop_secs + 60).min(super::service::LAUNCHD_EXIT_TIMEOUT_MAX);
        let have = plist_buddy(&path, "Print :ExitTimeOut")?;
        let command = if have.ok {
            format!("Set :ExitTimeOut {timeout}")
        } else {
            format!("Add :ExitTimeOut integer {timeout}")
        };
        let write = plist_buddy(&path, &command)?;
        if !write.ok {
            return Err(format!(
                "cannot rewrite {}: {}",
                path.display(),
                write.stderr.trim()
            ));
        }
        return Ok(());
    }
    let old = std::fs::read(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let text = String::from_utf8(old).map_err(|_| "the unit is not UTF-8".to_string())?;
    let mut done = false;
    let mut lines: Vec<String> = text
        .lines()
        .map(|line| match line.trim().strip_prefix("ExecStart=") {
            Some(rest) if !done => {
                done = true;
                let tail = rest.split_once(char::is_whitespace).map_or("", |(_, t)| t);
                format!("ExecStart={program} {tail}").trim_end().to_owned()
            }
            _ => line.to_owned(),
        })
        .collect();
    if !done {
        return Err(format!("{} has no ExecStart to rewrite", path.display()));
    }
    lines.retain(|l| !l.trim().starts_with("TimeoutStopSec="));
    if let Some(at) = lines.iter().position(|l| l.trim() == "[Service]") {
        lines.insert(at + 1, format!("TimeoutStopSec={}", stop_secs + 60));
    }
    let mut out = lines.join("\n");
    out.push('\n');
    super::state::atomic_write(&path, out.as_bytes(), 0o644)?;
    let reload = ctl(SYSTEMCTL, &["--user", "daemon-reload"])?;
    if reload.ok {
        Ok(())
    } else {
        Err(format!(
            "systemctl daemon-reload failed: {}",
            reload.stderr.trim()
        ))
    }
}

/// Put a saved job file back.
pub(super) fn restore_definition(label: &str, backup: &Path) -> Result<(), String> {
    let path = definition_path(label)?;
    let old =
        std::fs::read(backup).map_err(|e| format!("cannot read {}: {e}", backup.display()))?;
    super::state::atomic_write(&path, &old, 0o644)?;
    if !is_mac() {
        let reload = ctl(SYSTEMCTL, &["--user", "daemon-reload"])?;
        if !reload.ok {
            return Err(format!(
                "the job file is back, but systemctl daemon-reload failed: {}",
                reload.stderr.trim()
            ));
        }
    }
    Ok(())
}

/// Retry transient `launchctl bootstrap` failures (such as exit 5 immediately after
/// `bootout`) with short bounded backoff (5 attempts over 2.5 seconds).
pub(super) fn bootstrap_macos(label: &str, plist_text: &str) -> Result<(), String> {
    const BACKOFF_MS: [u64; 4] = [200, 400, 700, 1200];

    let dom = super::service::domain();
    let mut last_err = String::new();
    for attempt in 0..=BACKOFF_MS.len() {
        let boot = ctl(super::service::LAUNCHCTL, &["bootstrap", &dom, plist_text])?;
        // A job that is loaded already makes `bootstrap` fail; the kickstart still runs it.
        if boot.ok || super::service::is_loaded(label)? {
            return Ok(());
        }
        last_err = boot.stderr.trim().to_owned();
        if let Some(&delay_ms) = BACKOFF_MS.get(attempt) {
            std::thread::sleep(std::time::Duration::from_millis(delay_ms));
        }
    }
    Err(format!("the service did not load: {last_err}"))
}

pub(super) fn same_path(left: &Path, right: &Path) -> bool {
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => left == right,
    }
}

/// Confirm `label` belongs to `home` before stopping or restarting it.
pub(super) fn verify_service_home(
    label: &str,
    home: &Path,
    configured: bool,
) -> Result<(), super::switch::Outcome> {
    use super::service::{home_of, program_of};
    use super::switch::Outcome;
    if let Some(job_home) = home_of(label) {
        if !same_path(&job_home, home) {
            return Err(Outcome::refused(format!(
                "no service is installed for {} ({label} serves {}); run 'lastdb setup' or 'lastdb service install' for this home first.",
                home.display(),
                job_home.display()
            )));
        }
        return Ok(());
    }
    if !configured {
        return Err(Outcome::refused(format!(
            "no service is configured for {} and {label} does not declare LASTDB_HOME; run 'lastdb setup' or 'lastdb service adopt --label {label}' first.",
            home.display()
        )));
    }
    let expected = home.join("current/lastdbd");
    if program_of(label)
        .ok()
        .is_some_and(|program| same_path(&program, &expected))
    {
        return Ok(());
    }
    Err(Outcome::refused(format!(
        "service {label} does not appear to serve {}; inspect its definition before restarting.",
        home.display()
    )))
}

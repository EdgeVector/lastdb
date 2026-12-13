//! Loading a job and checking which home a job serves.

use std::path::Path;

use super::service::ctl;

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
            "no service is configured for {} and {label} does not declare LASTDB_HOME; run 'lastdb setup' first.",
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

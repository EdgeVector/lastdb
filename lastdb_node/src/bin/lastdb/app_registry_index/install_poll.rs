//! LaunchAgent setup for the periodic registry app updater on macOS.

#[cfg(target_os = "macos")]
fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

#[cfg(target_os = "macos")]
pub fn install_poll(data_home: &std::path::Path) -> Result<(), String> {
    use super::str_err;
    use std::fs;
    use std::path::PathBuf;
    use std::process::Command;
    use std::time::Duration;

    const BOOTSTRAP_BACKOFF_MS: [u64; 4] = [200, 400, 700, 1200];

    if std::env::var_os("LASTDB_APPS_ROOT").is_some() {
        return Ok(());
    }
    let home = PathBuf::from(std::env::var_os("HOME").ok_or("HOME is required")?);
    let agents = home.join("Library/LaunchAgents");
    for d in [&agents, &home.join(".local/state/lastdb-app-registry")] {
        fs::create_dir_all(d).map_err(str_err)?;
    }
    use crate::launchd_labels::{enforce, label_for, suffix_after, REGISTRY_BASE};
    let label = label_for(REGISTRY_BASE, data_home);
    let label = label.as_str();
    let plist = agents.join(format!("{label}.plist"));
    // The stamp is per home, so one home's hourly check never skips another's.
    let stamp = suffix_after(REGISTRY_BASE, label);
    enforce(label, &plist, data_home)?;
    let h = xml_escape(&home.display().to_string());
    let lastdb_home = xml_escape(&data_home.display().to_string());
    let off = std::env::var("LAST_STACK_APPS_OFF").unwrap_or_else(|_| "0".into());
    if off != "0" && off != "1" {
        return Err("LAST_STACK_APPS_OFF must be 0 or 1".into());
    }
    // One job keeps apps and the node itself up to date. The node check runs about every
    // hour: the stamp file is touched before each run, and a run that finds it newer
    // than 55 minutes skips the check. `$0` is the `lastdb` that follows the script.
    let script = xml_escape(&format!("\"$0\" app upgrade --all; s=\"$HOME/.local/state/lastdb-app-registry/upgrade-auto{stamp}.stamp\"; if [ -z \"$(/usr/bin/find \"$s\" -mmin -55 2>/dev/null)\" ]; then /usr/bin/touch \"$s\" && \"$0\" upgrade --auto; fi"));
    let data = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n<plist version=\"1.0\"><dict>\n<key>Label</key><string>{label}</string>\n<key>ProgramArguments</key><array><string>/bin/sh</string><string>-c</string><string>{script}</string><string>{h}/.local/bin/lastdb</string></array>\n<key>StartInterval</key><integer>900</integer>\n<key>EnvironmentVariables</key><dict><key>HOME</key><string>{h}</string><key>LASTDB_HOME</key><string>{lastdb_home}</string><key>PATH</key><string>/usr/bin:/bin:/usr/sbin:/sbin:{h}/.local/bin:/opt/homebrew/bin:/usr/local/bin:{h}/.bun/bin:{h}/.cargo/bin</string><key>LASTDB_APP_REGISTRY_POLL</key><string>1</string><key>LAST_STACK_APPS_OFF</key><string>{off}</string></dict>\n<key>StandardOutPath</key><string>{h}/.local/state/lastdb-app-registry/upgrade.log</string>\n<key>StandardErrorPath</key><string>{h}/.local/state/lastdb-app-registry/upgrade.err</string></dict></plist>\n"
    );
    let uid = Command::new("/usr/bin/id")
        .arg("-u")
        .output()
        .map_err(str_err)?;
    let dom = format!("gui/{}", String::from_utf8_lossy(&uid.stdout).trim());
    let target = format!("{dom}/{label}");
    if fs::read_to_string(&plist).ok().as_deref() == Some(&data) {
        if Command::new("/bin/launchctl")
            .args(["print", &target])
            .output()
            .map_err(str_err)?
            .status
            .success()
        {
            return Ok(());
        }
    } else {
        fs::write(&plist, data).map_err(str_err)?;
    }
    let _ = Command::new("/bin/launchctl")
        .args(["bootout", &target])
        .output();
    let mut last_err = String::new();
    for attempt in 0..=BOOTSTRAP_BACKOFF_MS.len() {
        let out = Command::new("/bin/launchctl")
            .args(["bootstrap", &dom])
            .arg(&plist)
            .output()
            .map_err(str_err)?;
        if out.status.success() {
            return Ok(());
        }
        let loaded = Command::new("/bin/launchctl")
            .args(["print", &target])
            .output()
            .is_ok_and(|p| p.status.success());
        if loaded {
            return Ok(());
        }
        last_err = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        if let Some(&delay_ms) = BOOTSTRAP_BACKOFF_MS.get(attempt) {
            std::thread::sleep(Duration::from_millis(delay_ms));
        }
    }
    if last_err.is_empty() {
        Err("could not load registry app updater".into())
    } else {
        Err(format!("could not load registry app updater: {last_err}"))
    }
}

#[cfg(not(target_os = "macos"))]
pub fn install_poll(_data_home: &std::path::Path) -> Result<(), String> {
    Ok(())
}

/// The updater LaunchAgent's stdout and stderr files (`install_poll.rs`) are cleared
/// at the start of a pass once either is larger than this (`1 MiB`, matching
/// `STEP_LOG_MAX_BYTES`). Nothing else rotates them.
const POLL_LOG_MAX_BYTES: u64 = 1024 * 1024;

/// Clear an oversized updater log. launchd opens both files for appending, so the
/// pass's own writes continue at the new end. Best effort: a failure here must not
/// stop the upgrade.
pub(crate) fn trim_poll_logs() {
    let Some(home) = std::env::var_os("HOME") else {
        return;
    };
    let dir = std::path::PathBuf::from(home).join(".local/state/lastdb-app-registry");
    for name in ["upgrade.err", "upgrade.log"] {
        let path = dir.join(name);
        let Ok(meta) = std::fs::metadata(&path) else {
            continue;
        };
        if meta.len() <= POLL_LOG_MAX_BYTES {
            continue;
        }
        let cleared = std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .and_then(|f| f.set_len(0));
        if cleared.is_ok() {
            eprintln!(
                "cleared {} ({} bytes, limit {POLL_LOG_MAX_BYTES})",
                path.display(),
                meta.len()
            );
        }
    }
}

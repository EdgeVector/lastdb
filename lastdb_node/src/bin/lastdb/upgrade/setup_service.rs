//! First use shares the updater's lock, staged binaries and service manager.
use super::config::Config;
use super::service_cmds::{install, install_update_check, link_cli, wait_ready};
use super::state::{self, LockError, Paths};
use super::{daemon, service};
use crate::launchd_labels::{label_for, DAEMON_BASE};
use std::fs;
use std::path::Path;

pub(crate) fn ensure_service(home: &Path) -> Result<(&'static str, String), String> {
    let paths = Paths::new(home);
    let marker = paths
        .dir()
        .join(disk_format::layout::UPGRADE_SETUP_PENDING_FILE);
    if !marker.try_exists().map_err(|e| e.to_string())? && daemon::health_ok(&paths.socket()) {
        ensure_reused_cli(home)?;
        return daemon::boot_identity(&paths.socket()).map(|(_, _, build)| ("reused", build));
    }
    let _lock = state::acquire_lock(&paths).map_err(|e| match e {
        LockError::Busy => "another setup or upgrade is running; retry when it finishes".into(),
        LockError::Other(detail) => detail,
    })?;
    let healthy = daemon::health_ok(&paths.socket());
    let pending = marker.try_exists().map_err(|e| e.to_string())?;
    let action = if healthy && !pending {
        ensure_reused_cli(home)?;
        "reused"
    } else {
        let (cfg, _) = Config::load(&paths)?;
        let label = &cfg
            .service_label
            .clone()
            .unwrap_or_else(|| label_for(DAEMON_BASE, &paths.home));
        let definition = service::definition_path(label)?;
        let defined = definition.symlink_metadata().is_ok();
        if defined {
            if let Some(job_home) = service::home_of(label) {
                if !super::service_jobfile::same_path(&job_home, &paths.home) {
                    return Err(format!(
                        "service label {label} at {} already serves {}, not {}; use that home or configure a distinct service_label in {}/upgrade/config.toml",
                        definition.display(),
                        job_home.display(),
                        paths.home.display(),
                        paths.home.display()
                    ));
                }
            }
        }
        if !pending && !defined {
            guard_fresh(&paths, label)?;
            state::atomic_write(&marker, b"1\n", disk_format::layout::PRIVATE_FILE_MODE)?;
        }
        if !defined && !paths.current().is_symlink() {
            let result = install(&paths)?;
            if result.code != 0 {
                return Err(result.message);
            }
            "installed"
        } else {
            resume(&paths, cfg, pending, healthy)?;
            "resumed"
        }
    };
    let (_, _, build) = daemon::boot_identity(&paths.socket())?;
    if marker.try_exists().map_err(|e| e.to_string())? {
        fs::remove_file(&marker).map_err(|e| format!("cannot complete setup: {e}"))?;
    }
    Ok((action, build))
}

fn guard_fresh(paths: &Paths, label: &str) -> Result<(), String> {
    if service::is_mac() {
        crate::launchd_labels::enforce(label, &service::definition_path(label)?, &paths.home)?;
    } else if service::is_loaded(label)? {
        return Err(format!(
            "a job named {label} is already loaded; inspect its definition and home"
        ));
    }
    if service::is_mac()
        && (service::definition_path("homebrew.mxcl.lastdb")?.exists()
            || service::is_loaded("homebrew.mxcl.lastdb")?)
    {
        return Err("a homebrew.mxcl.lastdb job exists; stop and remove it ('brew services stop lastdb'), then rerun setup".into());
    }
    if paths
        .home
        .join(lastdb_node::host::IDENTITY_KEY_FILE)
        .is_file()
    {
        return Ok(());
    }
    for entry in fs::read_dir(&paths.home).map_err(|e| e.to_string())? {
        let name = entry.map_err(|e| e.to_string())?.file_name();
        if name != disk_format::layout::UPGRADE_DIR
            && name != observability::USER_TELEMETRY_OPT_IN_FILE
            && name != lastdb_node::usage::DIR
        {
            return Err(format!(
                "existing unmanaged directory at {}; start its existing daemon or choose an empty --data-dir",
                paths.home.display()
            ));
        }
    }
    Ok(())
}

fn resume(paths: &Paths, mut cfg: Config, pending: bool, healthy: bool) -> Result<(), String> {
    let label = cfg
        .service_label
        .clone()
        .unwrap_or_else(|| label_for(DAEMON_BASE, &paths.home));
    let definition = service::definition_path(&label)?;
    if paths.link_version(&paths.current()).is_none() || !paths.current().join("lastdbd").is_file()
    {
        return Err(format!(
            "inspect {} and its service definition before rerunning setup",
            paths.current().display()
        ));
    }
    if definition.symlink_metadata().is_ok() {
        if cfg.service_label.as_deref() != Some(&label)
            || !super::service_jobfile::same_path(
                &service::program_of(&label)?,
                &paths.home.join("current/lastdbd"),
            )
            || service::home_of(&label)
                .is_none_or(|job_home| !super::service_jobfile::same_path(&job_home, &paths.home))
        {
            return Err(format!(
                "start the existing {label} job and verify its home before rerunning setup"
            ));
        }
    } else if pending && !service::is_loaded(&label)? {
        cfg.service_label = Some(label.clone());
        cfg.save(paths)?;
        service::write_definition(&label, &paths.home, cfg.stop_timeout_secs)?;
    } else {
        return Err(format!(
            "inspect the missing service definition for {label} before rerunning setup"
        ));
    }
    link_cli(&paths.home)?;
    if !healthy {
        service::start(&label)?;
        wait_ready(paths)?;
    }
    install_update_check(&paths.home)
}

fn ensure_reused_cli(home: &Path) -> Result<(), String> {
    if home.join("current/lastdb").is_file() {
        return link_cli(home);
    }
    let bin = std::env::var_os("HOME")
        .map(|h| std::path::PathBuf::from(h).join(".local/bin"))
        .ok_or("HOME is required")?;
    let link = bin.join("lastdb");
    if link
        .symlink_metadata()
        .is_ok_and(|meta| !meta.file_type().is_symlink() || link.exists())
    {
        return Ok(());
    }
    if let Ok(exe) = std::env::current_exe().and_then(fs::canonicalize) {
        if exe.is_file() {
            fs::create_dir_all(&bin)
                .map_err(|e| format!("cannot create {}: {e}", bin.display()))?;
            state::atomic_symlink(&link, &exe)?;
        }
    }
    Ok(())
}

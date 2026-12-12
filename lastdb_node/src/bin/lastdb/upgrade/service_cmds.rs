//! `lastdb service install` and `lastdb service adopt`: contract section 11.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use lastdb_node::profile::endpoints::Environment;

use super::args::ServiceCommand;
use super::commands::emit;
use super::config::{valid_label, Config};
use super::daemon;
use super::fetch::{cached_list, load_list};
use super::procs;
use super::service;
use super::stage::{self, Staged};
use super::state::{self, acquire_lock, atomic_symlink, LockError, Paths, DEFAULT_LABEL};
use super::switch::{note, poll, Outcome, Switch};

pub(crate) fn run_service(
    data_dir: Option<PathBuf>,
    command: &ServiceCommand,
) -> Result<(), String> {
    let home = lastdb_node::host::resolve_home(data_dir)?;
    let paths = Paths::new(&home);
    let _lock = match acquire_lock(&paths) {
        Ok(lock) => lock,
        Err(LockError::Busy) => {
            let busy = Outcome {
                code: 5,
                result: "busy",
                message: "another upgrade holds the lock; nothing changed.".into(),
            };
            let json = matches!(
                command,
                ServiceCommand::Install { json: true, .. }
                    | ServiceCommand::Adopt { json: true, .. }
                    | ServiceCommand::Restart { json: true }
            );
            return emit(json, &busy);
        }
        Err(LockError::Other(e)) => return Err(e),
    };
    let (json, outcome) = match command {
        ServiceCommand::Install { json, replace } => {
            replace.apply();
            (*json, install(&paths))
        }
        ServiceCommand::Adopt {
            label,
            accept_backup_behind,
            json,
        } => (*json, adopt(&paths, label, *accept_backup_behind)),
        ServiceCommand::Restart { json } => (*json, restart(&paths)),
    };
    emit(json, &outcome.unwrap_or_else(Outcome::refused))
}

/// The folder that holds this `lastdb` and its `lastdbd`.
fn installer_dir() -> Result<PathBuf, String> {
    let exe = std::env::current_exe()
        .and_then(fs::canonicalize)
        .map_err(|e| format!("cannot find this program: {e}"))?;
    let dir = exe
        .parent()
        .ok_or("this program has no folder")?
        .to_path_buf();
    if dir.join("lastdbd").is_file() && dir.join("lastdb").is_file() {
        Ok(dir)
    } else {
        Err(format!(
            "{} does not hold both lastdb and lastdbd; run this command from the unpacked release",
            dir.display()
        ))
    }
}

/// Keep the list entry of an installed pair when a verified list names exactly these
/// binaries. A pair that is not in a list stays without a record.
fn attach_release_record(paths: &Paths, staged: &Staged, env: Environment, channel: &str) {
    let list = cached_list(paths, env, channel).or_else(|| load_list(paths, env, channel).ok());
    let Some(list) = list else {
        return;
    };
    let Some(release) = list.releases.iter().find(|r| r.version == staged.version) else {
        return;
    };
    if let Err(e) = stage::attach_release(&staged.dir, release) {
        note(&format!(
            "no release record kept for {}: {e}",
            staged.version
        ));
    }
}

fn map_stage(e: &stage::StageError) -> Outcome {
    Outcome::refused(e.message().to_owned())
}

/// Make `~/.local/bin/lastdb` a link to `<home>/current/lastdb`. A regular file there is
/// left alone.
pub(super) fn link_cli(home: &Path) -> Result<(), String> {
    let bin = PathBuf::from(std::env::var_os("HOME").ok_or("HOME is required")?).join(".local/bin");
    fs::create_dir_all(&bin).map_err(|e| format!("cannot create {}: {e}", bin.display()))?;
    let link = bin.join("lastdb");
    if let Ok(meta) = fs::symlink_metadata(&link) {
        if !meta.file_type().is_symlink() {
            note(&format!(
                "{} is a regular file; it was not replaced",
                link.display()
            ));
            return Ok(());
        }
        // Only the default home owns the shared command. Another home leaves a working link alone.
        let own = fs::canonicalize(&link)
            .is_ok_and(|t| t.starts_with(crate::launchd_labels::canon(home)));
        if !own && link.exists() && !crate::launchd_labels::is_default_home(home) {
            note(&format!(
                "{} serves another home; it was not replaced",
                link.display()
            ));
            return Ok(());
        }
    }
    atomic_symlink(&link, &home.join("current/lastdb"))
}

/// The hourly update check: on macOS the app-registry LaunchAgent, which also runs
/// `lastdb upgrade --auto`; on Linux a systemd user timer.
pub(super) fn install_update_check(home: &Path) -> Result<(), String> {
    if service::is_mac() {
        return crate::app_registry_index::managed::install_poll(home);
    }
    let dir = PathBuf::from(std::env::var_os("HOME").ok_or("HOME is required")?)
        .join(".config/systemd/user");
    let h = home.display().to_string();
    let unit = format!(
        "[Unit]\nDescription=LastDB update check\n\n[Service]\nType=oneshot\nEnvironment=LASTDB_HOME={h}\nExecStart={h}/current/lastdb upgrade --auto\n"
    );
    let timer = "[Unit]\nDescription=LastDB update check, hourly\n\n[Timer]\nOnActiveSec=10min\nOnUnitActiveSec=1h\n\n[Install]\nWantedBy=timers.target\n";
    state::atomic_write(&dir.join("lastdb-upgrade.service"), unit.as_bytes(), 0o644)?;
    state::atomic_write(&dir.join("lastdb-upgrade.timer"), timer.as_bytes(), 0o644)?;
    for args in [
        &["--user", "daemon-reload"][..],
        &["--user", "enable", "--now", "lastdb-upgrade.timer"][..],
    ] {
        let out = procs::run(
            Path::new("/usr/bin/systemctl"),
            args,
            Duration::from_secs(60),
        )?;
        if !out.ok {
            return Err(format!(
                "systemctl {}: {}",
                args.join(" "),
                out.stderr.trim()
            ));
        }
    }
    Ok(())
}

pub(super) fn install(paths: &Paths) -> Result<Outcome, String> {
    let home = &paths.home;
    let (mut cfg, _) = Config::load(paths)?;
    let label = cfg
        .service_label
        .clone()
        .unwrap_or_else(|| crate::launchd_labels::label_for(DEFAULT_LABEL, home));
    let definition = service::definition_path(&label)?;
    if definition.exists() {
        return Ok(Outcome::refused(format!(
            "{} already exists. For an existing job run 'lastdb service adopt --label {label}'.",
            definition.display()
        )));
    }
    if daemon::health_ok(&paths.socket()) {
        return Ok(Outcome::refused(
            "a daemon already serves this home. Run 'lastdb service adopt --label <label>' for its job.",
        ));
    }
    if fs::symlink_metadata(paths.current()).is_ok() {
        return Ok(Outcome::refused(format!(
            "{} already exists; this home is not fresh.",
            paths.current().display()
        )));
    }
    if service::is_mac() {
        if let Err(refusal) = crate::launchd_labels::enforce(&label, &definition, home) {
            return Ok(Outcome::refused(refusal));
        }
    }
    let env = Environment::for_upgrade()?;
    let staged = match stage::stage_pair(paths, &installer_dir()?, home) {
        Ok(staged) => staged,
        Err(e) => return Ok(map_stage(&e)),
    };
    attach_release_record(paths, &staged, env, &cfg.channel);
    atomic_symlink(
        &paths.current(),
        &PathBuf::from("programs").join(&staged.version),
    )?;
    cfg.service_label = Some(label.clone());
    cfg.save(paths)?;
    service::write_definition(&label, home, cfg.stop_timeout_secs)?;
    link_cli(home)?;
    note("starting the service");
    service::start(&label)?;
    if let Err(e) = wait_ready(paths) {
        return Ok(Outcome::needs_human(format!(
            "the service {label} started but {e}. See {}/logs.",
            home.display()
        )));
    }
    install_update_check(home)?;
    Ok(Outcome::upgraded(format!(
        "installed {label}: lastdbd {} runs from {}/current.",
        staged.version,
        home.display()
    )))
}

pub(super) fn wait_ready(paths: &Paths) -> Result<(), String> {
    let socket = paths.socket();
    poll(Duration::from_secs(120), Duration::from_secs(2), || {
        daemon::health_ok(&socket)
            .then_some(())
            .ok_or_else(|| "the daemon does not answer /health".to_string())
    })
}

fn adopt(paths: &Paths, label: &str, accept_behind: bool) -> Result<Outcome, String> {
    let home = &paths.home;
    if !valid_label(label) {
        return Ok(Outcome::refused(
            "the label has characters a job label cannot hold.",
        ));
    }
    let definition = service::definition_path(label)?;
    if !definition.exists() {
        return Ok(Outcome::refused(format!(
            "no job {label} exists at {}.",
            definition.display()
        )));
    }
    if let Some(job_home) = service::home_of(label) {
        let same = fs::canonicalize(&job_home).ok() == fs::canonicalize(home).ok();
        if !same {
            return Ok(Outcome::refused(format!(
                "the job {label} runs the home {}, not {}.",
                job_home.display(),
                home.display()
            )));
        }
    }
    let (mut cfg, _) = Config::load(paths)?;
    // A job that already runs `<home>/current/lastdbd` still needs adopting when this
    // home has never recorded it: a hand-made job (the shape the pre-updater primary
    // uses) points `current` outside `programs/`, and `lastdb upgrade` sends that home
    // here. Only a home whose config names this label is already adopted. The rewrite
    // below then only sets the stop timeout; the program path stays the same.
    if cfg.service_label.as_deref() == Some(label)
        && service::program_of(label)? == home.join("current/lastdbd")
    {
        return Ok(Outcome::refused(format!(
            "{label} is already adopted and runs {}/current/lastdbd. Use 'lastdb upgrade'.",
            home.display()
        )));
    }
    if let Ok(meta) = fs::symlink_metadata(paths.current()) {
        if !meta.file_type().is_symlink() {
            return Ok(Outcome::refused(format!(
                "{} is a real folder, not a link. Adopt moves nothing inside the home; move it aside first.",
                paths.current().display()
            )));
        }
    }
    if !daemon::health_ok(&paths.socket()) {
        return Ok(Outcome::refused("the daemon must run to be adopted."));
    }
    // The running build's own program names its version: this build does not read another
    // build's daemon.
    let from = match super::step_run::program_of_job(label)
        .and_then(|program| super::step_run::probe(&program, home))
    {
        Ok(probe) => probe.build,
        Err(e) => return Ok(Outcome::refused(e)),
    };
    if !state::valid_version_dir(&from) {
        return Ok(Outcome::refused(
            "the running daemon reports a build that cannot name a folder.",
        ));
    }
    let env = Environment::for_upgrade()?;
    let staged = match stage::stage_pair(paths, &installer_dir()?, home) {
        Ok(staged) => staged,
        Err(e) => return Ok(map_stage(&e)),
    };
    attach_release_record(paths, &staged, env, &cfg.channel);
    let outcome = Switch {
        paths,
        cfg: &cfg,
        label,
        from,
        to: staged.version,
        trigger: "manual",
        accept_behind,
        adopt: true,
        reject_from: false,
    }
    .run();
    if outcome.code != 0 {
        return Ok(outcome);
    }
    cfg.service_label = Some(label.to_owned());
    cfg.save(paths)?;
    link_cli(home)?;
    install_update_check(home)?;
    Ok(outcome)
}

fn restart(paths: &Paths) -> Result<Outcome, String> {
    let (cfg, _) = Config::load(paths)?;
    let configured = cfg.service_label.is_some();
    let label = cfg
        .service_label
        .as_deref()
        .unwrap_or(DEFAULT_LABEL)
        .to_owned();
    let definition = service::definition_path(&label)?;
    if !definition.exists() {
        return Ok(Outcome::refused(format!(
            "no service {label} is installed at {}; run 'lastdb setup' or 'lastdb service install' first.",
            definition.display()
        )));
    }
    if let Err(refused) =
        super::service_jobfile::verify_service_home(&label, &paths.home, configured)
    {
        return Ok(refused);
    }
    if let Err(e) = service::stop_time_ok(&label, cfg.stop_timeout_secs) {
        return Ok(Outcome::refused(e));
    }
    let stop_wait = Duration::from_secs(service::stop_wait_secs(&label, cfg.stop_timeout_secs));
    let old_pid = service::service_pid(&label)?;
    if service::is_loaded(&label)? || old_pid.is_some() || daemon::health_ok(&paths.socket()) {
        note(&format!("stopping {label}"));
        let _ = service::stop(&label, stop_wait);
        let socket = paths.socket();
        if let Err(e) = poll(stop_wait, Duration::from_millis(200), || {
            let pid_gone = old_pid.is_none_or(|pid| !procs::alive(pid));
            if pid_gone && !daemon::health_ok(&socket) {
                Ok(())
            } else {
                Err("the daemon did not exit within its stop window".to_owned())
            }
        }) {
            return Ok(Outcome::needs_human(format!(
                "stopping {label} failed: {e}. Inspect {}/logs.",
                paths.home.display()
            )));
        }
    }
    note(&format!("starting {label}"));
    if let Err(e) = service::start(&label) {
        return Ok(Outcome::needs_human(format!(
            "the service {label} stopped but did not start: {e}. Run '{}'.",
            service::start_command(&label)
        )));
    }
    if let Err(e) = wait_ready(paths) {
        return Ok(Outcome::needs_human(format!(
            "the service {label} started but {e}. See {}/logs.",
            paths.home.display()
        )));
    }
    Ok(Outcome {
        code: 0,
        result: "restarted",
        message: format!(
            "restarted {label}: lastdbd is serving {}.",
            paths.home.display()
        ),
    })
}

//! Background followers: long-running app commands that LastDB keeps running.
//!
//! An app lists them in `install.background` of `lastdb-app.json`:
//! `[{"command": "lastseek", "args": ["follow"]}]`. `command` names one of the
//! app's own `links`. The list is part of the install plan, so it is part of
//! the install hash: the owner accepts it with the first install of an app
//! they name. A dependency's followers, and every change to an installed
//! app's followers, apply without a question (Tom, 2026-12-11, so LastSeek
//! keeps its indexes current on its own).
//!
//! `lastdbd` starts `lastdb app supervise` and starts it again if it exits
//! (`lastdb_node::jobs::app_followers`). The supervisor reads the installed
//! receipts every [`SCAN`]. It runs each follower of an active app through
//! `lastdb app run <app> <command> <args>`, the normal launcher, so the
//! sandbox and the app socket are the same as for any launch, and the socket
//! lives as long as the follower. It starts a follower again after it exits,
//! with a backoff, replaces it when the app's version changes, and stops it
//! when the app is removed or made inactive. Output goes to
//! `<home>/logs/app-followers/<app>.<command>.log`.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::managed;
use super::managed_manifest::InstallPlan;

/// How often the supervisor reads the installed receipts.
const SCAN: Duration = Duration::from_secs(5);
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(300);
/// A follower that ran this long before it exited starts again at once.
const HEALTHY_RUN: Duration = Duration::from_secs(600);
const MAX_FOLLOWERS: usize = 4;
const MAX_ARGS: usize = 32;
const LOG_ROTATE_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackgroundCommand {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
}

/// Each follower names one of the app's own link commands (lowercase set).
pub(super) fn validate(
    list: &[BackgroundCommand],
    commands: &HashSet<String>,
) -> Result<(), String> {
    if list.len() > MAX_FOLLOWERS {
        return Err(format!(
            "install.background lists at most {MAX_FOLLOWERS} commands"
        ));
    }
    for follower in list {
        if !commands.contains(&follower.command.to_ascii_lowercase()) {
            return Err(format!(
                "install.background command '{}' is not one of the app's links",
                follower.command
            ));
        }
        if follower.args.len() > MAX_ARGS
            || follower
                .args
                .iter()
                .any(|arg| arg.len() > 256 || arg.contains('\0'))
        {
            return Err(format!(
                "install.background '{}' takes at most {MAX_ARGS} arguments of at most 256 bytes",
                follower.command
            ));
        }
    }
    Ok(())
}

/// Print the followers for install consent.
pub(crate) fn print_background(install: &Value) {
    for follower in install
        .get("background")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let Some(command) = follower.get("command").and_then(Value::as_str) else {
            continue;
        };
        let args: Vec<&str> = follower
            .get("args")
            .and_then(Value::as_array)
            .map(|args| args.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        eprintln!(
            "    background (LastDB keeps it running): {command} {}",
            args.join(" ")
        );
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    app: String,
    sha: String,
    command: String,
    args: Vec<String>,
}

struct Running {
    child: Child,
    started: Instant,
}

struct Wait {
    next: Instant,
    backoff: Duration,
}

/// `lastdb app supervise`: run until the parent (`lastdbd`) is gone.
pub(crate) fn supervise(home: &Path) -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| format!("finding lastdb: {e}"))?;
    let logs = home.join("logs").join("app-followers");
    fs::create_dir_all(&logs).map_err(|e| format!("creating {}: {e}", logs.display()))?;
    // SAFETY: getppid has no preconditions.
    let parent = unsafe { libc::getppid() };
    let mut running: BTreeMap<Key, Running> = BTreeMap::new();
    let mut waits: BTreeMap<Key, Wait> = BTreeMap::new();
    let mut desired = BTreeSet::new();
    loop {
        // SAFETY: getppid has no preconditions.
        if unsafe { libc::getppid() } != parent {
            for (key, run) in std::mem::take(&mut running) {
                stop(&key, run);
            }
            return Ok(());
        }
        match wanted() {
            Ok(now) => desired = now,
            Err(error) => eprintln!("lastdb app supervise: reading installed apps: {error}"),
        }
        let gone: Vec<Key> = running
            .keys()
            .filter(|k| !desired.contains(*k))
            .cloned()
            .collect();
        for key in gone {
            if let Some(run) = running.remove(&key) {
                stop(&key, run);
            }
        }
        waits.retain(|key, _| desired.contains(key));
        reap(&mut running, &mut waits);
        let now = Instant::now();
        for key in &desired {
            if running.contains_key(key) || waits.get(key).is_some_and(|w| w.next > now) {
                continue;
            }
            match start(&exe, home, &logs, key) {
                Ok(child) => {
                    running.insert(
                        key.clone(),
                        Running {
                            child,
                            started: now,
                        },
                    );
                }
                Err(error) => {
                    eprintln!("lastdb app supervise: {} {}: {error}", key.app, key.command);
                    delay(&mut waits, key, Duration::ZERO);
                }
            }
        }
        std::thread::sleep(SCAN);
    }
}

/// The followers of every active installed app.
fn wanted() -> Result<BTreeSet<Key>, String> {
    let root = managed::apps_root()?;
    let mut keys = BTreeSet::new();
    let entries = match fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(keys),
        Err(error) => return Err(format!("{}: {error}", root.display())),
    };
    for entry in entries.flatten() {
        let Ok(app) = entry.file_name().into_string() else {
            continue;
        };
        if !super::valid_app_id(&app) {
            continue;
        }
        let current = root.join(&app).join("current");
        let Ok(receipt) = managed::receipt(&current) else {
            continue;
        };
        if receipt.inactive {
            continue;
        }
        let Ok(plan) = InstallPlan::load(&current.join("source"), &app) else {
            continue;
        };
        for follower in plan.background {
            keys.insert(Key {
                app: app.clone(),
                sha: receipt.sha.clone(),
                command: follower.command,
                args: follower.args,
            });
        }
    }
    Ok(keys)
}

fn start(exe: &Path, home: &Path, logs: &Path, key: &Key) -> Result<Child, String> {
    let log = log_file(&logs.join(format!("{}.{}.log", key.app, key.command)))?;
    let err = log.try_clone().map_err(|e| e.to_string())?;
    Command::new(exe)
        .args(["app", "run", &key.app, &key.command])
        .args(&key.args)
        .env("LASTDB_HOME", home)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err))
        .spawn()
        .map_err(|e| format!("could not start: {e}"))
}

/// Collect followers that exited and schedule their next start.
fn reap(running: &mut BTreeMap<Key, Running>, waits: &mut BTreeMap<Key, Wait>) {
    let exited: Vec<(Key, Duration)> = running
        .iter_mut()
        .filter_map(|(key, run)| match run.child.try_wait() {
            Ok(Some(status)) => {
                eprintln!(
                    "lastdb app supervise: {} {} exited: {status}",
                    key.app, key.command
                );
                Some((key.clone(), run.started.elapsed()))
            }
            Ok(None) => None,
            Err(_) => Some((key.clone(), run.started.elapsed())),
        })
        .collect();
    for (key, ran) in exited {
        running.remove(&key);
        delay(waits, &key, ran);
    }
}

fn delay(waits: &mut BTreeMap<Key, Wait>, key: &Key, ran: Duration) {
    let backoff = match waits.get(key) {
        _ if ran >= HEALTHY_RUN => FIRST_BACKOFF,
        Some(wait) => (wait.backoff * 2).min(MAX_BACKOFF),
        None => FIRST_BACKOFF,
    };
    waits.insert(
        key.clone(),
        Wait {
            next: Instant::now() + backoff,
            backoff,
        },
    );
}

/// Ask a follower to stop, then end it if it has not stopped in 3 seconds.
fn stop(key: &Key, mut run: Running) {
    if let Ok(pid) = libc::pid_t::try_from(run.child.id()) {
        // SAFETY: the pid is our own child, which has not been reaped yet.
        unsafe { libc::kill(pid, libc::SIGTERM) };
    }
    let until = Instant::now() + Duration::from_secs(3);
    while Instant::now() < until {
        if matches!(run.child.try_wait(), Ok(Some(_))) {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    eprintln!(
        "lastdb app supervise: {} {} did not stop; ending it",
        key.app, key.command
    );
    let _ = run.child.kill();
    let _ = run.child.wait();
}

fn log_file(path: &Path) -> Result<fs::File, String> {
    if fs::metadata(path).is_ok_and(|meta| meta.len() > LOG_ROTATE_BYTES) {
        let _ = fs::rename(path, path.with_extension("log.1"));
    }
    let mut options = fs::OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(path)
        .map_err(|e| format!("{}: {e}", path.display()))
}

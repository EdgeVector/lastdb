//! Keep `lastdb app supervise` running while the node runs.
//!
//! The supervisor runs installed apps' background followers (`install.background`
//! in `lastdb-app.json`; see the `lastdb` CLI's `app_registry_index::background`).
//! It reads app receipts, which only the CLI knows how to read, so the node
//! starts the `lastdb` program installed beside `lastdbd` rather than doing the
//! work here. The supervisor runs in its own process group with its followers.
//! When the node stops, the group gets SIGTERM, then SIGKILL after 3 seconds.
//! A supervisor that exits is started again after 1 second, doubling to 5
//! minutes. Its output goes to `<home>/logs/app-followers/supervisor.log`.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::task::JoinHandle;
use tracing::Instrument;

use crate::host::Host;

const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(300);
const HEALTHY_RUN: Duration = Duration::from_secs(600);

pub fn spawn(host: &Arc<Host>, shutdown: &Arc<AtomicBool>) -> JoinHandle<()> {
    let (host, shutdown) = (Arc::clone(host), Arc::clone(shutdown));
    tokio::spawn(
        async move {
            let Some(cli) = lastdb_cli() else {
                tracing::warn!(target: "lastdbd::app_followers", "no lastdb program beside lastdbd; app followers do not run");
                return;
            };
            let mut child: Option<(Child, Instant)> = None;
            let mut next = Instant::now();
            let mut backoff = FIRST_BACKOFF;
            while !shutdown.load(Ordering::Acquire) {
                if let Some((running, started)) = child.as_mut() {
                    if !matches!(running.try_wait(), Ok(None)) {
                        backoff = if started.elapsed() >= HEALTHY_RUN {
                            FIRST_BACKOFF
                        } else {
                            (backoff * 2).min(MAX_BACKOFF)
                        };
                        tracing::warn!(target: "lastdbd::app_followers", "app supervisor exited; starting it again in {backoff:?}");
                        next = Instant::now() + backoff;
                        child = None;
                    }
                } else if Instant::now() >= next {
                    match start(&cli, &host.home) {
                        Ok(started) => child = Some((started, Instant::now())),
                        Err(error) => {
                            tracing::warn!(target: "lastdbd::app_followers", %error, "could not start the app supervisor");
                            backoff = (backoff * 2).min(MAX_BACKOFF);
                            next = Instant::now() + backoff;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            if let Some((running, _)) = child {
                stop_group(running).await;
            }
        }
        .in_current_span(),
    )
}

/// The `lastdb` program installed beside this `lastdbd`.
fn lastdb_cli() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    let cli = exe.parent()?.join("lastdb");
    cli.is_file().then_some(cli)
}

fn start(cli: &Path, home: &Path) -> std::io::Result<Child> {
    let logs = home.join("logs").join("app-followers");
    std::fs::create_dir_all(&logs)?;
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(logs.join("supervisor.log"))?;
    let err = log.try_clone()?;
    let mut cmd = Command::new(cli);
    cmd.args(["app", "supervise"])
        .env("LASTDB_HOME", home)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    os_compat::unix::process::CommandExt::process_group(&mut cmd, 0);
    cmd.spawn()
}

/// SIGTERM to the supervisor's group (it and its followers), SIGKILL after 3 s.
async fn stop_group(mut child: Child) {
    let Ok(group) = libc::pid_t::try_from(child.id()) else {
        let _ = child.kill();
        return;
    };
    // SAFETY: the group is the one this node started for its own child.
    unsafe { libc::kill(-group, libc::SIGTERM) };
    let until = Instant::now() + Duration::from_secs(3);
    while Instant::now() < until {
        if !matches!(child.try_wait(), Ok(None)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Followers can outlive the supervisor; the group kill ends them too.
    // SAFETY: as above.
    unsafe { libc::kill(-group, libc::SIGKILL) };
    let _ = child.wait();
}

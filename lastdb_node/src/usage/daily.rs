//! `daily_active`: at most once per UTC day per home, from the daemon or from the
//! first command of the day. Only buckets and flags leave the machine.

use super::{dir, emit, resolve};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

const DAY_FILE: &str = "last-daily";
const DAY_MS: u64 = 86_400_000;

fn today() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(0) / DAY_MS)
}

fn count_dirs(root: &Path, needs: Option<&str>) -> usize {
    fs::read_dir(root).map_or(0, |entries| {
        entries
            .flatten()
            .filter(|e| e.path().is_dir() && needs.is_none_or(|n| e.path().join(n).exists()))
            .count()
    })
}

fn apps_root() -> Option<PathBuf> {
    std::env::var_os("LASTDB_APPS_ROOT")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share/lastdb-apps"))
        })
}

fn props(home: &Path) -> Vec<(&'static str, Value)> {
    let apps = apps_root().map_or(0, |r| count_dirs(&r, Some("current")));
    let databases = count_dirs(&home.join(disk_format::layout::DATABASES_DIR), None);
    vec![
        ("apps", json!(usage_events::apps_bucket(apps))),
        (
            "databases",
            json!(usage_events::databases_bucket(databases)),
        ),
        (
            "cloud",
            json!(home
                .join(disk_format::layout::CLOUD_CREDENTIALS_FILE)
                .is_file()),
        ),
    ]
}

/// Count today as done without sending. `lastdb setup` calls this: its own events already
/// report the day, and the `lastdb` programs it starts must not send a `daily_active`.
pub fn mark_today(home: &Path) {
    if super::private_dir(home).is_ok() {
        let _ = super::write_private(&dir(home).join(DAY_FILE), &format!("{}\n", today()));
    }
}

/// Send `daily_active` if none went out today for this home.
pub fn daily_active(home: &Path) {
    if !home.is_dir() || !resolve(home).enabled {
        return;
    }
    let marker = dir(home).join(DAY_FILE);
    let day = today().to_string();
    if fs::read_to_string(&marker).is_ok_and(|t| t.trim() == day) {
        return;
    }
    if super::private_dir(home).is_err()
        || super::write_private(&marker, &format!("{day}\n")).is_err()
    {
        return;
    }
    emit(home, "daily_active", &props(home));
}

/// The daemon checks ten minutes after it starts, then every hour. Each send is
/// detached and capped at 2 s. The first wait keeps a daemon that `lastdb setup`
/// just started from sending before setup has recorded the home's settings.
pub fn spawn_daily_loop(home: PathBuf) {
    super::record_env_opt_out(&home, false);
    let _ = std::thread::Builder::new()
        .name("usage-daily".into())
        .spawn(move || {
            std::thread::sleep(Duration::from_secs(600));
            loop {
                daily_active(&home);
                super::finish();
                std::thread::sleep(Duration::from_secs(3600));
            }
        });
}

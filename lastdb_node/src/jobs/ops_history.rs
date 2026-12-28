//! The node's request history. Once a minute the daemon appends one JSON line to a file in
//! `<home>/ops-history/`: the requests completed since the line before, in the shape of
//! `GET /api/v2/ops`. `lastdb ops --since` reads the files and sums a window.
//!
//! A line holds `ts` (unix seconds), `pid`, `start_ts` (the daemon's start), `uptime_secs`,
//! `interval_secs` (the time since the previous line, or since the start for the first line
//! of a daemon), `build`, and the changes: `calls`, `schemas`, `write_phases` (null when no
//! write committed), `commit_log` (of the default database; null when its store has no commit
//! log or is not open) and `databases` (the `commit_log` of every open database, by id). Only
//! rows with a new request appear. `slowest_ns` is the slowest single value in that interval.
//!
//! The files are diagnostic, not data. They are written without a flush to the drive, so a
//! power cut may lose the last minutes, and the requests of the last minute before a crash
//! are not written. They are not LastDB records, and they lie outside `data/`: a snapshot
//! lists only the store's own files, so no backup, snapshot or upload holds them. `store`
//! names the caps.

mod store;
mod window;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use disk_format::dto_ops::{OpsCommitLogSample, OpsDatabaseSample, OpsHistorySample};
use fold_db::fold_db_core::FoldDB;
use tokio::task::JoinHandle;
use tracing::Instrument;

use crate::host::Host;

pub use window::window;

/// The folder of the history files in the node home.
pub const DIR: &str = disk_format::layout::OPS_HISTORY_DIR;
const INTERVAL: Duration = Duration::from_secs(60);

/// Append one line a minute until `shutdown`, then one last line for the time since.
pub fn spawn_periodic(host: Arc<Host>, shutdown: Arc<AtomicBool>) -> JoinHandle<()> {
    tokio::spawn(
        async move {
            let mut writer = store::Writer::new(host.home.join(DIR));
            let mut marks = Marks::new();
            loop {
                let stopping = wait(&shutdown).await;
                let (now, line) = sample_line(&host, &mut marks);
                let dir = host.home.join(DIR);
                writer = tokio::task::spawn_blocking(move || {
                    writer.append(&line, now);
                    writer
                })
                .await
                .unwrap_or_else(|_| store::Writer::new(dir));
                if stopping {
                    break;
                }
            }
        }
        .in_current_span(),
    )
}

/// Wait one interval. True when the node is stopping.
async fn wait(shutdown: &AtomicBool) -> bool {
    let until = Instant::now() + INTERVAL;
    while Instant::now() < until {
        if shutdown.load(Ordering::Acquire) {
            return true;
        }
        let rest = until.saturating_duration_since(Instant::now());
        tokio::time::sleep(Duration::from_millis(250).min(rest)).await;
    }
    shutdown.load(Ordering::Acquire)
}

/// Monotonic elapsed seconds at the previous line, and the commit log totals of each
/// database at the previous line, by id.
struct Marks {
    started: Instant,
    elapsed_secs: u64,
    commit_logs: HashMap<String, (u64, u64)>,
}

impl Marks {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            elapsed_secs: 0,
            commit_logs: HashMap::new(),
        }
    }

    /// What the commit log of the database `id` did since the previous line. `None` when
    /// its store has no commit log.
    fn commit_log_since(&mut self, id: &str, store: &FoldDB) -> Option<OpsCommitLogSample> {
        let stats = store.db_ops().native_runtime().commit_log_stats()?;
        let (mut flushes, mut flush_micros) = self.commit_logs.get(id).copied().unwrap_or_default();
        // A log opened again counts from zero.
        if stats.flushes < flushes {
            (flushes, flush_micros) = (0, 0);
        }
        self.commit_logs
            .insert(id.to_owned(), (stats.flushes, stats.total_flush_micros));
        Some(OpsCommitLogSample {
            flushes: stats.flushes - flushes,
            flush_micros: stats.total_flush_micros.saturating_sub(flush_micros),
            memory_commits: stats.memory_commits,
            memory_bytes: stats.memory_bytes,
        })
    }
}

fn sample_line(host: &Host, marks: &mut Marks) -> (u64, Vec<u8>) {
    let now = fold_db::clock::unix_secs();
    let elapsed_secs = marks.started.elapsed().as_secs();
    let interval_secs = elapsed_secs.saturating_sub(marks.elapsed_secs);
    marks.elapsed_secs = elapsed_secs;
    let uptime_secs = now.saturating_sub(host.process_start_ts);
    let ops = host.ops.sample();
    // `commit_log` is of the default database, as before. `databases` has every open one.
    let default_id = host.owned.default_id();
    let mut commit_log = None;
    let mut databases = BTreeMap::new();
    for database in host.databases.all() {
        let sample = marks.commit_log_since(&database.id, &database.store);
        if database.id == default_id {
            commit_log = sample.clone();
        }
        databases.insert(
            database.id.clone(),
            OpsDatabaseSample { commit_log: sample },
        );
    }
    let sample = OpsHistorySample {
        ts: now,
        pid: os_compat::process_id(),
        start_ts: host.process_start_ts,
        uptime_secs,
        interval_secs,
        build: Some(crate::version::build_version().to_owned()),
        calls: ops.calls,
        schemas: ops.schemas,
        write_phases: ops.write_phases,
        commit_log,
        databases,
    };
    let mut bytes = serde_json::to_vec(&sample).unwrap_or_default();
    bytes.push(b'\n');
    (now, bytes)
}

//! The commit log line of `lastdb status`, from `/api/v2/status`, and the warm set
//! line, from `/api/v2/db/storage`.

use std::path::Path;
use std::time::Duration;

use fold_db::storage::disk_pack::{HOME_FORMAT, HOME_FORMAT_FILE};
use lastdb_api::{
    CliWarmSet, DatabasesListItem, NodeStatusBody, StatusCloudSync, StatusCommitLog,
    StatusDatabaseRow, StatusDatabasesSummary,
};

use super::snapshot_line::size;

pub(crate) fn commit_log_line(log: &StatusCommitLog) -> String {
    format!(
        "Commit log: {} flushes, mean {} µs, slowest {} µs; {} commits ({} bytes) not yet in a run",
        log.flushes,
        log.mean_flush_micros,
        log.slowest_flush_micros,
        log.memory_commits,
        log.memory_bytes
    )
}

/// The warm set counters from `/api/v2/db/storage`. `hits` and `misses`
/// count record fetches since the daemon started: a hit is answered from
/// memory, a miss from disk. `None` when the daemon is not serving.
pub(crate) fn warm_set(running: bool, socket: &Path, budget: Duration) -> Option<CliWarmSet> {
    if !running {
        return None;
    }
    let native = super::uds_client::Client::at(socket)
        .timeout(budget)
        .call::<lastdb_api::route::DbStorageGetRoute>(&lastdb_api::DatabaseScopeQuery::default())
        .ok()?;
    let disk = native.native_disk;
    Some(CliWarmSet {
        records: disk.warm_records,
        used_bytes: disk.core_warm_bytes.used_bytes,
        limit_bytes: disk.core_warm_bytes.limit_bytes,
        hits: disk.core_warm_hits,
        misses: disk.core_warm_misses,
        purged: disk.core_warm_purged,
    })
}

pub(crate) fn warm_set_line(warm: &CliWarmSet) -> String {
    let (hits, misses) = (warm.hits, warm.misses);
    let fetches = hits.saturating_add(misses);
    let share = if fetches == 0 {
        String::from("no fetches yet")
    } else {
        format!("{:.1}% from memory", hits as f64 * 100.0 / fetches as f64)
    };
    format!(
        "Warm set: {} records, {} of {}; {hits} hits, {misses} misses ({share}); {} purged",
        warm.records,
        size(warm.used_bytes),
        size(warm.limit_bytes),
        warm.purged
    )
}

/// The database lines of `lastdb status`, from `databases` of `/api/v2/status`: how many are
/// open, each one whose store did not open, with the cause, and each one that waits for its
/// birth. The node serves the others.
fn database_lines(databases: &StatusDatabasesSummary) -> Vec<String> {
    let mut lines = vec![format!("Databases: {} open", databases.open)];
    for database in &databases.all {
        let (id, default, state, spool) = match database {
            StatusDatabaseRow::Open(row) => (
                &row.id,
                row.default,
                "open",
                format!(", spool {} of {} sent", row.spool_acked, row.spool_head),
            ),
            StatusDatabaseRow::Closed(row) => (
                &row.id,
                row.default,
                match row.state {
                    lastdb_api::ClosedDatabaseState::Waiting => "waiting",
                    lastdb_api::ClosedDatabaseState::Unavailable => "unavailable",
                },
                String::new(),
            ),
        };
        let default = if default { " (default)" } else { "" };
        lines.push(format!("Database {id}{default}: {state}{spool}"));
    }
    for database in &databases.unavailable {
        lines.push(format!(
            "Database {} is unavailable: {}",
            database.id, database.error
        ));
    }
    for database in &databases.waiting {
        lines.push(format!(
            "Database {} is not open yet: {}",
            database.id, database.error
        ));
    }
    if let Some(error) = &databases.registry_error {
        lines.push(format!("Databases: {error}"));
    }
    lines
}

/// Print the warm set line and the database lines of `lastdb status`.
pub(crate) fn print_local(warm: Option<&CliWarmSet>, status: Option<&NodeStatusBody>) {
    if let Some(warm) = warm {
        println!("{}", warm_set_line(warm));
    }
    for line in status
        .iter()
        .flat_map(|status| database_lines(&status.databases))
    {
        println!("{line}");
    }
}

/// Print upgrade, telemetry, sync transport, and layout lines at the end of `lastdb status`.
pub(super) fn print_tail(home: &Path) {
    println!("{}", super::upgrade::status_line(home));
    let telemetry = if observability::user_telemetry_opted_in(Some(home)) {
        "Telemetry: on (opt-in; run 'lastdb telemetry off' to disable)"
    } else {
        "Telemetry: off (opt-in; run 'lastdb telemetry on' to enable scrubbed crash reports)"
    };
    println!("{telemetry}");
    let transport = if home.join(lastdb_node::host::R2_MODE).exists() {
        "Direct Sync"
    } else {
        "Relay Sync"
    };
    println!("Sync transport: {transport}");
    if has_record_store_marker(home) {
        println!(
            "Layout: format {HOME_FORMAT} record home (records and blobs stores, snapshot layout 1, typed range keys)"
        );
    }
}

/// What this node's key may do in a database now: the words of the row's `may` that are
/// true. A database whose store is not open reports none.
pub(super) fn held_words(database: &DatabasesListItem) -> String {
    let words: Vec<&str> = database.may.map_or_else(Vec::new, |may| {
        [
            ("read", may.read),
            ("write", may.write),
            ("propose", may.propose),
            ("attach_files", may.attach_files),
            ("grant", may.grant),
            ("snapshot", may.snapshot),
            ("cleanup", may.cleanup),
        ]
        .into_iter()
        .filter_map(|(word, on)| on.then_some(word))
        .collect()
    });
    if words.is_empty() {
        "-".into()
    } else {
        words.join(",")
    }
}

fn has_record_store_marker(home: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(home.join("databases")) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path().join("data").join(HOME_FORMAT_FILE);
        std::fs::read(path)
            .ok()
            .and_then(|bytes| disk_format::versions::read_home_marker(&bytes))
            .is_some_and(|marker| marker.opened_by(HOME_FORMAT))
    })
}

pub(super) struct StatusJsonInput<'a> {
    pub(super) home: &'a Path,
    pub(super) socket: &'a Path,
    pub(super) running: bool,
    pub(super) daemon_status: String,
    pub(super) health_error: Option<String>,
    pub(super) daemon_build: Option<&'a str>,
    pub(super) cloud_sync: Option<StatusCloudSync>,
    pub(super) warm_set: Option<CliWarmSet>,
    pub(super) databases: Option<StatusDatabasesSummary>,
}

pub(super) fn status_json(input: StatusJsonInput<'_>) -> lastdb_api::CliStatusJson {
    let cli_build = lastdb_node::version::build_version();
    let agree = input
        .daemon_build
        .map(|b| if b == cli_build { "match" } else { "mismatch" });
    let note = "daemon_build is what the PROCESS reports; cli_build is this binary. null daemon_build = no status reply, build unknown — not agreement";
    lastdb_api::CliStatusJson {
        home: input.home.display().to_string(),
        socket: input.socket.display().to_string(),
        relay_url: lastdb_node::cloud::relay_base_url(input.home),
        app_socket: input
            .socket
            .with_file_name(lastdb_node::lastdb_uds::APP_SOCKET_FILE_NAME)
            .display()
            .to_string(),
        running: input.running,
        daemon_status: input.daemon_status,
        daemon_pid_alive: input.running,
        health_error: input.health_error,
        daemon_build: input.daemon_build.map(str::to_owned),
        cli_build: cli_build.to_owned(),
        build_agreement: agree.map(str::to_owned),
        cloud_sync: input.cloud_sync,
        warm_set: input.warm_set,
        notes: vec![note.to_owned()],
        databases: input.databases,
        telemetry_enabled: observability::user_telemetry_opted_in(Some(input.home)),
        upgrade: super::upgrade::status_line(input.home),
    }
}

//! Node status, database catalog, storage cleanup, and admin backup commands.

use super::*;
use lastdb_api::route::{
    DatabaseDbCleanupRequestRoute, DatabaseDbCleanupStatusRoute, DatabasesCreateRoute,
    DatabasesListRoute, DbCleanupRequestRoute, DbCleanupStatusRoute, StatusRoute,
};
use lastdb_api::{
    CreateDatabaseRequest, DatabaseRowState, DatabasesListItem, DatabasesListReply, DbCleanupPhase,
    DbCleanupReply, DbCleanupRequest, DbCleanupStatus, NodeStatusBody, StatusCloudSync,
};
use lastdb_node::lastdb_uds::{
    admin_handler_timeout_override, valid_selector, DEFAULT_CLI_UDS_TIMEOUT_SECS,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub(crate) struct DatabaseTarget {
    pub(crate) socket: PathBuf,
    pub(crate) selector: Option<String>,
}

impl DatabaseTarget {
    pub(crate) fn open(data_dir: Option<PathBuf>, selector: Option<&str>) -> Result<Self, String> {
        let (_, socket) = resolve_client_home_and_socket(data_dir)?;
        let selector = selector
            .map(|value| resolve_database(&socket, value))
            .transpose()?;
        Ok(Self { socket, selector })
    }

    /// A typed client of this target's owner socket.
    pub(crate) fn client(&self) -> Client {
        Client::at(&self.socket)
    }
}

fn fetch_databases(socket: &Path) -> Result<DatabasesListReply, String> {
    Client::at(socket)
        .timeout(Duration::from_secs(10))
        .get::<DatabasesListRoute>()
        .map_err(|error| format!("database list: {}", describe(&error)))
}

fn resolve_database(socket: &Path, selector: &str) -> Result<String, String> {
    if !valid_selector(selector) {
        return Err("invalid database ID or name".into());
    }
    if selector == "personal" {
        return Ok(selector.to_owned());
    }
    let rows = fetch_databases(socket)?.databases;
    if let Some(db) = rows
        .iter()
        .find(|db| db.id == selector || db.name.as_deref() == Some(selector))
    {
        return resolved_row(selector, db);
    }
    if is_database_id(selector) {
        return Ok(selector.to_owned());
    }
    Err("database is not registered on this node".into())
}

fn resolved_row(selector: &str, db: &DatabasesListItem) -> Result<String, String> {
    if is_database_id(selector) {
        return Ok(selector.to_owned());
    }
    if !is_database_id(&db.id) {
        return Err("database is not registered on this node".into());
    }
    Ok(db.id.clone())
}

/// Local owned database ids are Hex32 (db verifying key).
fn is_database_id(value: &str) -> bool {
    mutation_log::DatabaseId::from_hex(value).is_ok()
}

pub(super) fn list_databases(data_dir: Option<PathBuf>, json_only: bool) -> Result<(), String> {
    let target = DatabaseTarget::open(data_dir, None)?;
    let resp = fetch_databases(&target.socket)?;
    if json_only {
        println!(
            "{}",
            serde_json::to_string(&resp).map_err(|e| e.to_string())?
        );
        return Ok(());
    }
    for db in &resp.databases {
        print_database_row(db);
    }
    Ok(())
}

pub(super) fn create_database(
    data_dir: Option<PathBuf>,
    name: &str,
    json: bool,
) -> Result<(), String> {
    if !lastdb_node::profile::valid_database_name(name) {
        return Err("invalid database name".into());
    }
    let target = DatabaseTarget::open(data_dir, None)?;
    let body = CreateDatabaseRequest {
        name: name.to_owned(),
        database_id: None,
    };
    let database = target
        .client()
        .timeout(Duration::from_secs(30))
        .call::<DatabasesCreateRoute>(&body)
        .map_err(|error| format!("database create: {}", describe(&error)))?
        .database;
    if json {
        print_pretty_json(&database);
        return Ok(());
    }
    print_database_row(&database);
    Ok(())
}

fn database_state_word(state: DatabaseRowState) -> &'static str {
    match state {
        DatabaseRowState::Ready => "ready",
        DatabaseRowState::Restoring => "restoring",
    }
}

fn print_database_row(database: &DatabasesListItem) {
    let id = database.id.as_str();
    let name = database.name.as_deref().unwrap_or(id);
    let state = database_state_word(database.state);
    let held = super::status_lines::held_words(database);
    println!("{name}\t{id}\t{held}\t{state}");
}

pub(super) fn status(
    data_dir: Option<PathBuf>,
    json: bool,
    timeout_secs: Option<u64>,
) -> Result<bool, String> {
    let def = admin_handler_timeout_override()
        .unwrap_or(Duration::from_secs(DEFAULT_CLI_UDS_TIMEOUT_SECS));
    let budget = timeout_secs
        .filter(|&s| s > 0)
        .map_or(def, Duration::from_secs);
    let (home, socket) = resolve_client_home_and_socket(data_dir)?;
    let health = probe_health(&socket);
    let running = health.is_ok();
    let status_val: Option<NodeStatusBody> = running
        .then(|| {
            Client::at(&socket)
                .timeout(budget)
                .get::<StatusRoute>()
                .ok()
        })
        .flatten()
        .map(|reply| reply.status);
    let daemon_build = status_val.as_ref().map(|s| s.build.version.as_str());
    let cloud_sync = status_val.as_ref().map(|s| s.cloud_sync.clone());
    let warm = super::status_lines::warm_set(running, &socket, budget);
    let daemon_status = health.as_ref().map_or_else(
        |e| format!("lastdbd: not reachable — {e}"),
        |()| String::from("serving"),
    );
    if json {
        let payload = super::status_lines::status_json(super::status_lines::StatusJsonInput {
            home: &home,
            socket: &socket,
            running,
            daemon_status,
            health_error: health.err(),
            daemon_build,
            cloud_sync,
            warm_set: warm,
            databases: status_val.as_ref().map(|s| s.databases.clone()),
        });
        print_pretty_json(&payload);
    } else {
        println!(
            "{}\nHome: {}\nSocket: {}",
            if running {
                "lastdbd: serving"
            } else {
                &daemon_status
            },
            home.display(),
            socket.display()
        );
        if let Some(ver) = daemon_build {
            println!("Build: {ver}");
        }
        if let Some(status) = status_val.as_ref() {
            println!("Uptime: {}s", status.uptime_secs);
        }
        if let Some(log) = status_val.as_ref().and_then(|s| s.commit_log.as_ref()) {
            println!("{}", super::status_lines::commit_log_line(log));
        }
        super::status_lines::print_local(warm.as_ref(), status_val.as_ref());
        if let Some(line) = cloud_sync.as_ref().and_then(format_cloud_sync_line) {
            println!("{line}");
        }
        for line in cloud_sync
            .iter()
            .flat_map(super::snapshot_line::snapshot_lines)
        {
            println!("{line}");
        }
        for line in cloud_sync
            .iter()
            .flat_map(super::snapshot_line::storage_lines)
        {
            println!("{line}");
        }
        for line in cloud_sync
            .iter()
            .flat_map(super::usage_line::status_tail_lines)
        {
            println!("{line}");
        }
        super::status_lines::print_tail(&home);
    }
    Ok(running)
}

fn format_cloud_sync_line(sync: &StatusCloudSync) -> Option<String> {
    let last_error = sync.last_error.as_deref();
    if !sync.connected && !sync.payment_hold && last_error.is_none() {
        return None;
    }
    let env = sync.environment.as_deref().unwrap_or("unknown");
    let base = if sync.connected {
        if sync.captures_accepted {
            format!("connected ({env})")
        } else {
            format!("connected ({env}, local capture pending restart)")
        }
    } else {
        String::from("disconnected")
    };
    if sync.payment_hold {
        let detail = last_error.unwrap_or(lastdb_node::cloud::PAYMENT_REQUIRED_MESSAGE);
        Some(format!("Cloud sync: {base} — payment hold: {detail}"))
    } else if let Some(err) = last_error {
        Some(format!("Cloud sync: {base} — error: {err}"))
    } else {
        Some(format!("Cloud sync: {base}"))
    }
}

pub(super) fn run_admin(data_dir: Option<PathBuf>, action: AdminCommand) -> Result<(), String> {
    match action {
        AdminCommand::Storage(AdminStorageCommand::Cleanup {
            database,
            status,
            wait,
            timeout,
            json,
        }) => {
            let (_, socket) = resolve_client_home_and_socket(data_dir)?;
            require_reachable(&socket)?;
            // The same call for every database: the scoped route names one by id or name.
            db_cleanup(&socket, database.as_deref(), status, wait, timeout, json)
        }
        AdminCommand::Backup(b) => admin_backup_command(data_dir, b),
        AdminCommand::AlternateKeys(AdminAlternateKeysCommand::Check(args)) => {
            alternate_index(data_dir, lastdb_api::DbAlternateIndexAction::Check, &args)
        }
        AdminCommand::AlternateKeys(AdminAlternateKeysCommand::Rebuild(args)) => {
            alternate_index(data_dir, lastdb_api::DbAlternateIndexAction::Rebuild, &args)
        }
    }
}

/// One cleanup call: the status, or a new request, of the default database or of `database`.
fn cleanup_call(
    socket: &Path,
    database: Option<&str>,
    request: bool,
    timeout: Duration,
) -> Result<DbCleanupStatus, String> {
    let client = Client::at(socket).timeout(timeout);
    let body = DbCleanupRequest::default();
    let reply: Result<DbCleanupReply, lastdb_api::Error> = match (database, request) {
        (None, false) => client.get::<DbCleanupStatusRoute>(),
        (None, true) => client.call::<DbCleanupRequestRoute>(&body),
        (Some(id), false) => client
            .param("database", id)
            .get::<DatabaseDbCleanupStatusRoute>(),
        (Some(id), true) => client
            .param("database", id)
            .call::<DatabaseDbCleanupRequestRoute>(&body),
    };
    let s = reply
        .map_err(|error| format!("cleanup: {}", describe(&error)))?
        .cleanup;
    if s.complete != (s.phase == DbCleanupPhase::Complete) {
        return Err("cleanup response has inconsistent completion fields".into());
    }
    Ok(s)
}

fn db_cleanup(
    socket: &Path,
    database: Option<&str>,
    status_only: bool,
    wait: bool,
    timeout: u64,
    json: bool,
) -> Result<(), String> {
    let first_timeout = if status_only {
        Duration::from_secs(30)
    } else {
        lastdb_node::lastdb_uds::admin_handler_timeout()
    };
    let mut s = cleanup_call(socket, database, !status_only, first_timeout)?;
    let id = s.request_id.clone();
    let (started, limit) = (Instant::now(), Duration::from_secs(timeout));
    while wait && !s.complete {
        if s.phase == DbCleanupPhase::RecoveryRequired || s.request_id.is_none() {
            print_cleanup_status(&s, json);
            return Err(s
                .last_error
                .unwrap_or_else(|| "no cleanup request is active".into()));
        }
        let Some(left) = limit.checked_sub(started.elapsed()) else {
            print_cleanup_status(&s, json);
            return Err("cleanup remains incomplete; its durable request continues after this client timeout".into());
        };
        std::thread::sleep(Duration::from_millis(250).min(left));
        if let Some(left) = limit.checked_sub(started.elapsed()) {
            s = cleanup_call(socket, database, false, Duration::from_secs(30).min(left))?;
            if s.request_id != id {
                return Err("the latest cleanup request changed while this client waited".into());
            }
        }
    }
    print_cleanup_status(&s, json);
    Ok(())
}

fn print_cleanup_status(s: &DbCleanupStatus, json: bool) {
    if json {
        print_pretty_json(s);
        return;
    }
    println!("Cleanup: {:?}", s.phase);
    if let Some(id) = &s.request_id {
        println!("  request: {id}");
    }
    for (label, m) in [("main", &s.main), ("file blobs", &s.cas)] {
        println!(
            "  {label}: {} tiered, {} merge inputs, {} held bytes",
            m.tiered_runs, m.merging_runs, m.held_retired_bytes
        );
    }
    if let Some(b) = &s.completed_through {
        println!(
            "  completed through: main {}, file blobs {}",
            b.main_frontier, b.cas_frontier
        );
    }
    if let Some(err) = &s.last_error {
        println!("  error: {err}");
    }
    println!(
        "  Scope: data already deleted from the active stores. Backup copies remain separate."
    );
}

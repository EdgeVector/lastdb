//! Backup connection setup, snapshot requests, and recovery-home commands.

use super::*;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

#[path = "cloud_cmds/account.rs"]
mod account;
#[path = "cloud_cmds/preference.rs"]
mod preference;
pub(crate) use preference::{
    deletion_warning, free_deletion_warning, free_months_line, free_reminder,
};
#[path = "cloud_cmds/databases.rs"]
mod databases;
#[path = "cloud_cmds/dev_key_cmds.rs"]
mod dev_key_cmds;
#[path = "cloud_cmds/dev_keys.rs"]
mod dev_keys;
#[path = "cloud_cmds/earnings.rs"]
mod earnings;
#[path = "cloud_cmds/enrollment_home.rs"]
mod enrollment_home;
#[path = "cloud_cmds/restore.rs"]
mod restore;
#[path = "cloud_cmds/setup.rs"]
mod setup;

pub(super) use account::cloud_account_command;
pub(crate) use dev_keys::{
    check_publishing_account, issue_bound_developer_key, list_developer_keys_for_home,
    normalize_developer_key_prefix, revoke_developer_key_for_home, with_publishing_credential,
};
pub(crate) use earnings::{
    developer_bill_credit, developer_earnings, developer_payout, developer_payout_setup,
};

/// The longest a `--wait` snapshot or sweep waits. A large store uploads for a while.
const SNAPSHOT_WAIT: Duration = Duration::from_secs(1800);

/// One kind of request that `/api/v2/backup/snapshot` queues for the sync loop.
struct Queued {
    /// True for a sweep (`"sweep": true` in the body), false for a snapshot.
    sweep: bool,
    /// True for the first snapshot of a copied home that erases the relay copy first
    /// (`"erase_old_backup": true`).
    erase: bool,
    /// The name of the command in an error.
    label: &'static str,
    /// What is printed when the command does not wait.
    queued: &'static str,
    /// The error when the wait ends first.
    late: &'static str,
}

const SNAPSHOT: Queued = Queued {
    sweep: false,
    erase: false,
    label: "backup snapshot",
    queued: "Queued snapshot of the personal database",
    late: "the snapshot did not reach the relay in time",
};

const ERASE_AND_SNAPSHOT: Queued = Queued {
    sweep: false,
    erase: true,
    label: "backup snapshot",
    queued: "Queued: erase the old relay copy of the personal database, then publish this home's first snapshot",
    late: "the erase and the snapshot did not finish in time",
};

const SWEEP: Queued = Queued {
    sweep: true,
    erase: false,
    label: "backup sweep",
    queued: "Queued a sweep of the relay storage of the personal database; `lastdb status` shows what the relay holds after it",
    late: "the sweep did not finish in time",
};

pub(super) fn backup_command(
    data_dir: Option<PathBuf>,
    action: BackupCommand,
) -> Result<(), String> {
    match action {
        BackupCommand::Snapshot {
            database,
            wait,
            erase_old_backup,
        } => {
            let kind = if erase_old_backup {
                &ERASE_AND_SNAPSHOT
            } else {
                &SNAPSHOT
            };
            queue(data_dir, database.as_deref(), wait, kind)
        }
        BackupCommand::Sweep { database, wait } => {
            queue(data_dir, database.as_deref(), wait, &SWEEP)
        }
        BackupCommand::Connect(a) => setup::run_connect(data_dir, &a),
        BackupCommand::Restore(args) => {
            let expanded = data_dir
                .map(lastdb_node::profile::paths::expand_tilde_path)
                .transpose()?;
            restore::run(expanded.as_deref(), &args)
        }
    }
}

fn queue(
    data_dir: Option<PathBuf>,
    database: Option<&str>,
    wait: bool,
    kind: &Queued,
) -> Result<(), String> {
    let (_home, socket) = resolve_client_home_and_socket(data_dir)?;
    require_reachable(&socket)?;
    let body = lastdb_api::BackupSnapshotRequest {
        database: database.map(str::to_owned),
        sweep: kind.sweep,
        erase_old_backup: kind.erase,
        erase_relay_copy: false,
    };
    let reply = Client::at(&socket)
        .call::<lastdb_api::route::BackupSnapshotRequestRoute>(&body)
        .map_err(|error| format!("{}: {}", kind.label, describe(&error)))?;
    if reply.nonce.is_empty() {
        return Err(format!("{} response missing nonce", kind.label));
    }
    if !wait {
        println!("{}", kind.queued);
        return Ok(());
    }
    wait_for(&socket, &reply.nonce, &reply.database, kind)
}

/// Wait until the daemon answered the request `nonce` of the database `database_id`, then print
/// its report as JSON.
fn wait_for(socket: &Path, nonce: &str, database_id: &str, kind: &Queued) -> Result<(), String> {
    let query = lastdb_api::BackupSnapshotQuery {
        database: Some(database_id.to_owned()),
        nonce: (!kind.sweep).then(|| nonce.to_owned()),
        sweep: kind.sweep.then(|| nonce.to_owned()),
    };
    let client = Client::at(socket).timeout(Duration::from_secs(10));
    let deadline = Instant::now() + SNAPSHOT_WAIT;
    loop {
        if let Ok(reply) = client.call::<lastdb_api::route::BackupSnapshotStatusRoute>(&query) {
            if reply.ready {
                println!(
                    "{}",
                    serde_json::to_string(&reply.report).map_err(|_| "bad reply")?
                );
                return Ok(());
            }
            if let Some(error) = reply.error.filter(|s| !s.is_empty()) {
                return Err(error);
            }
        }
        if Instant::now() >= deadline {
            return Err(kind.late.into());
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

pub(super) fn admin_backup_command(
    data_dir: Option<PathBuf>,
    action: AdminBackupCommand,
) -> Result<(), String> {
    match action {
        AdminBackupCommand::Init(a) => setup::run_init(data_dir.as_deref(), &a),
        AdminBackupCommand::RecoverCredentialsHome(args) => {
            let expanded = data_dir
                .map(lastdb_node::profile::paths::expand_tilde_path)
                .transpose()?;
            restore::recover_credentials_home(expanded.as_deref(), args)
        }
    }
}

pub(super) fn print_backup<T: serde::Serialize>(value: &T, json: bool) -> Result<(), String> {
    if !json {
        println!("Signed backup");
    }
    println!(
        "{}",
        serde_json::to_string_pretty(value).map_err(|_| "cannot encode backup result")?
    );
    Ok(())
}

pub(super) fn wake_and_check_restart(data_dir_explicit: bool, home: &Path) -> bool {
    let socket = setup::daemon_socket(data_dir_explicit, home);
    let timeout = Duration::from_millis(500);
    let uncaptured = status_captures_accepted(&socket, timeout) == Some(false);
    let restarting = Client::at(&socket)
        .timeout(timeout)
        .get::<lastdb_api::route::CloudWakeRoute>()
        .is_ok_and(|reply| reply.restarting);
    if !uncaptured {
        return false;
    }
    if restarting {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(200));
            if status_captures_accepted(&socket, timeout) == Some(true) {
                return false;
            }
        }
    }
    true
}

fn status_captures_accepted(socket: &Path, timeout: Duration) -> Option<bool> {
    Client::at(socket)
        .timeout(timeout)
        .get::<lastdb_api::route::StatusRoute>()
        .ok()
        .map(|reply| reply.status.cloud_sync.captures_accepted)
}

pub(super) fn print_connect_guidance(restart_required: bool, json: bool) {
    if json {
        return;
    }
    println!(
        "Important: save your 24-word recovery phrase offline ('lastdb identity recovery-phrase') — it is required to restore this account on a new Mac."
    );
    if restart_required {
        println!(
            "Note: the running daemon started before cloud sync was connected. Restart it ('lastdb service restart' or restart lastdbd) so new writes are captured to LastDB Cloud."
        );
    }
}

pub(super) fn read_stdin_no_control(
    limit: usize,
    label: &str,
) -> Result<Zeroizing<String>, String> {
    let text = read_stdin_secret(limit, label)?;
    (!text.chars().any(char::is_control))
        .then_some(text)
        .ok_or_else(|| format!("{label} is invalid"))
}

pub(super) fn read_stdin_secret(limit: usize, label: &str) -> Result<Zeroizing<String>, String> {
    let mut bytes = Zeroizing::new(Vec::new());
    std::io::stdin()
        .lock()
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| format!("cannot read {label}"))?;
    if bytes.len() > limit {
        return Err(format!("{label} exceeds its byte limit"));
    }
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| format!("{label} must be UTF-8"))?
        .trim();
    (!text.is_empty())
        .then(|| Zeroizing::new(text.to_owned()))
        .ok_or_else(|| format!("{label} is empty"))
}

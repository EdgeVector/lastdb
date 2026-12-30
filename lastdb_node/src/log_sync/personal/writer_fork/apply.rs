//! Give each store its plan. The stores are open under the new device id and serve nothing yet.

use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::storage::disk_backup::accepted::{Entry, LocalEntry, OwnStream};
use mutation_log::SignedEntry;

use super::{clear, plan_path, Plan, PLAN_LIMIT};
use crate::host::databases::Database;
use crate::host::Host;
use crate::log_sync::direct_r2::{grant_publish, new_writer, paths};
use crate::profile::private_fs as disk;

/// Apply the plan of every open database. A database that keeps its plan stays closed, because
/// its store would otherwise sign entries that no reader could follow.
pub(super) async fn all(host: &Host, from: &str) -> Result<(), String> {
    for database in host.databases.all() {
        if let Err(error) = Box::pin(one(host, &database, from)).await {
            let id = database.id.clone();
            tracing::warn!(target: "lastdbd::log_sync", %id, %error, "a database stays closed until it changed its stream");
            host.databases.hold(&id);
            let cause = format!("this database did not change to its new stream: {error}");
            if let Some(evicted) = host.databases.evict_held(&id, cause) {
                let _ = evicted.store.shutdown().await;
            }
        }
    }
    if plans_left(host)? {
        return Err("a database still has to change its stream".into());
    }
    clear(&host.home)?;
    tracing::info!(target: "lastdbd::log_sync", "this home writes a new stream; another copy of it writes the old one");
    Ok(())
}

fn plans_left(host: &Host) -> Result<bool, String> {
    match std::fs::read_dir(paths::writer_fork_plans(&host.home)) {
        Ok(mut plans) => Ok(plans.next().is_some()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("the stream changes cannot be listed: {error}")),
    }
}

async fn one(host: &Host, database: &Database, from: &str) -> Result<(), String> {
    let path = plan_path(&host.home, &database.id);
    let Some(bytes) = disk::read_limited(&path, PLAN_LIMIT)
        .map_err(|error| format!("its plan cannot be read: {error}"))?
    else {
        return Ok(());
    };
    let plan: Plan = serde_json::from_slice(&bytes).map_err(|_| "its plan is not valid")?;
    let own = plan.entries.last().map(|last| OwnStream {
        head: LocalEntry {
            seq: last.header().seq,
            hash: last.id().to_hex(),
            time: last.header().time_ms,
        },
        sent: 0,
        unsent: plan.entries.iter().map(entry).collect(),
    });
    let rows: Vec<LogRow> = plan
        .rows
        .into_iter()
        .map(|(key, value)| LogRow { key, value })
        .collect();
    let runtime = database.store.db_ops().native_runtime();
    runtime
        .continue_on_new_stream(own, &rows)
        .await
        .map_err(|error| error.to_string())?;
    let grants = plan.entries.iter().filter_map(|entry| match entry {
        SignedEntry::Grant { body, .. } => Some((entry, body)),
        _ => None,
    });
    for (old, (entry, body)) in plan.grants.iter().zip(grants) {
        grant_publish::replace(host, &database.id, body, entry, old)?;
    }
    new_writer::enroll_again(host, database, from).await?;
    disk::remove_private(&path).map_err(|error| format!("its plan cannot be removed: {error}"))
}

fn entry(signed: &SignedEntry) -> Entry {
    Entry {
        sequence: signed.header().seq,
        signed: signed.frame().to_vec(),
        file: None,
        extra_files: Vec::new(),
    }
}

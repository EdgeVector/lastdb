//! Sign the unsent entries of every database again for the new stream. Only plan files are
//! written: the stores and the device id stay as they are.

use std::sync::Arc;

use disk_format::dto_share::GrantOperationRow;
use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::fold_db_core::FoldDB;
use fold_db::storage::disk_backup::accepted::LocalEntry;
use mutation_log::{SignedEntry, StreamId};

use super::super::cited;
use super::{databases, plan_path, Plan, PLAN_LIMIT};
use crate::database_author::{can_resign, Moved};
use crate::host::databases::Database;
use crate::host::Host;
use crate::profile::private_fs as disk;

/// The spool is read this many entries at a time.
const PAGE: u32 = relay_protocol::MAX_BATCH_U32;
const ROW_PAGE: usize = 500;

/// Whether every database of the home can change its stream now.
pub(super) async fn check(host: &Host) -> Result<(), String> {
    for database in databases(host)? {
        unsent(&database).await?;
    }
    Ok(())
}

/// Write the plan of every database that captures its writes.
pub(super) async fn all(host: &Host, to: StreamId) -> Result<(), String> {
    for database in databases(host)? {
        let Some(entries) = unsent(&database).await? else {
            continue;
        };
        let plan = sign(host, &database, &entries, to).await?;
        let bytes = serde_json::to_vec(&plan).map_err(|_| "cannot encode a stream change")?;
        if bytes.len() > PLAN_LIMIT {
            return Err(format!("database {} has too much unsent", database.id));
        }
        disk::write_private(&plan_path(&host.home, &database.id), &bytes)
            .map_err(|error| format!("a stream change cannot be kept: {error}"))?;
    }
    Ok(())
}

/// The unsent entries of the store, in order. `None` for a store that captures nothing.
async fn unsent(database: &Database) -> Result<Option<Vec<SignedEntry>>, String> {
    let runtime = database.store.db_ops().native_runtime();
    if !runtime.captures_accepted() {
        return Ok(None);
    }
    let status = runtime.accepted_status();
    if status.gap || status.snapshot_required {
        return Err(format!(
            "the spool of database {} is not ready",
            database.id
        ));
    }
    let mut entries = Vec::new();
    let mut after = status.acked;
    while after < status.head {
        let runtime = Arc::clone(&runtime);
        let page = tokio::task::spawn_blocking(move || runtime.accepted_prefix(after, PAGE))
            .await
            .map_err(|_| "the spool reader stopped".to_owned())?
            .map_err(|error| format!("the spool could not be read: {error:?}"))?;
        if page.items.is_empty() {
            return Err("the spool holds fewer entries than it names".into());
        }
        for item in page.items {
            let entry = SignedEntry::from_frame(&item.signed)
                .map_err(|_| "a spool entry is not a signed entry".to_owned())?;
            can_resign(&entry).map_err(|why| format!("database {}: {why}", database.id))?;
            after = item.sequence;
            entries.push(entry);
        }
    }
    Ok(Some(entries))
}

async fn sign(
    host: &Host,
    database: &Database,
    entries: &[SignedEntry],
    to: StreamId,
) -> Result<Plan, String> {
    let author = crate::database_author::of(&host.home, &database.id)
        .ok_or("a database has no author on this node")?;
    let mut moved = Moved::new();
    let mut previous: Option<LocalEntry> = None;
    let mut plan = Plan {
        entries: Vec::with_capacity(entries.len()),
        grants: Vec::new(),
        rows: Vec::new(),
    };
    for entry in entries {
        let signed = author.resign(entry, to, previous.as_ref(), &moved)?;
        let (id, header) = (signed.id(), signed.header());
        previous = Some(LocalEntry {
            seq: header.seq,
            hash: id.to_hex(),
            time: header.time_ms,
        });
        moved.insert(entry.id(), (id, header.seq));
        if matches!(entry, SignedEntry::Grant { .. }) {
            plan.grants.push(entry.id().to_hex());
            plan.rows.extend(grant_rows(entry, &signed)?);
        }
        plan.entries.push(signed);
    }
    plan.rows
        .extend(operation_rows(&database.store, &moved).await?);
    plan.rows.extend(heads(&database.store, to, &moved).await?);
    Ok(plan)
}

fn pair(row: LogRow) -> (String, Option<Vec<u8>>) {
    (row.key, row.value)
}

/// The rows of a grant under its new id. Its old row leaves the grant book, so that no later
/// grant cites an entry that only this device holds. The old cited row stays: a member may
/// have written under the grant already, and the cloud gave that member the old entry.
fn grant_rows(
    old: &SignedEntry,
    new: &SignedEntry,
) -> Result<Vec<(String, Option<Vec<u8>>)>, String> {
    let mut rows: Vec<_> = cited::authored_rows(new, &new.id(), &[])?
        .into_iter()
        .map(pair)
        .collect();
    rows.push((cited::grant_key(old)?, None));
    Ok(rows)
}

/// The retry rows of the grants that moved, with the new ids.
async fn operation_rows(
    store: &FoldDB,
    moved: &Moved,
) -> Result<Vec<(String, Option<Vec<u8>>)>, String> {
    let manager = store.mutation_manager();
    let mut rows = Vec::new();
    let mut after: Option<String> = None;
    while !moved.is_empty() {
        let page = manager
            .signed_log_rows(
                crate::log_sync::grant_operation::PREFIX,
                after.as_deref(),
                ROW_PAGE,
            )
            .await
            .map_err(|error| format!("grant operation rows could not be read: {error}"))?;
        let full = page.len() == ROW_PAGE;
        after = page.last().map(|(key, _)| key.clone()).or(after);
        for (key, value) in page {
            let mut row: GrantOperationRow = serde_json::from_slice(&value)
                .map_err(|_| "a grant operation row is not valid".to_owned())?;
            let Some((id, seq)) = mutation_log::EntryId::from_hex(&row.grant.entry_id)
                .ok()
                .and_then(|id| moved.get(&id))
            else {
                continue;
            };
            (row.grant.entry_id, row.grant.seq) = (id.to_hex(), *seq);
            let value = serde_json::to_vec(&row).map_err(|_| "cannot encode a grant operation")?;
            rows.push((key, Some(value)));
        }
        if !full {
            break;
        }
    }
    Ok(rows)
}

/// The row of the owner's device heads, when it names an entry that moved.
async fn heads(
    store: &FoldDB,
    to: StreamId,
    moved: &Moved,
) -> Result<Option<(String, Option<Vec<u8>>)>, String> {
    let mut heads = cited::heads(store).await?;
    let mut changed = false;
    for head in &mut heads {
        if let Some((id, seq)) = moved.get(&head.entry_id) {
            (head.stream, head.entry_id, head.seq) = (to, *id, *seq);
            changed = true;
        }
    }
    changed
        .then(|| cited::heads_row(&heads).map(pair))
        .transpose()
}

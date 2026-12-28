//! Put the owner's newest snapshot in place of what this node holds of a received database.
//!
//! A database that was joined now holds nothing. One that came through the relay log keeps the
//! stream of this device (`personal::direct_change`), and its old store serves requests until
//! the snapshot is downloaded and checked. The open of the store then moves the files in.

use std::path::Path;
use std::sync::Arc;

use cloud_log_storage::OwnedDatabase;
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use fold_db::storage::disk_pack::LAYOUT_FILE;
use mutation_log::SignedEntry;

use super::{DirectLink, Stop, NO_SNAPSHOT};
use crate::host::databases::{self, Captures, Entry};
use crate::host::Host;
use crate::log_sync::direct_r2::reader::snapshot;
use crate::log_sync::direct_r2::{paths, DirectRead};
use crate::log_sync::personal::direct_snapshot::{files, staged_creation, SelectedSnapshot};
use crate::log_sync::personal::{direct_change, Ctx, SyncDatabase};
use crate::log_sync::relay::RelayClient;
use crate::snapshot_move::{begin_before_first_open, released, staging_of};

const CHANGES: &str = "changing to Direct Sync";

/// The entry of an open database that came through the relay log, once its link says where
/// its Direct Sync files are. `None` for every other database.
pub(super) fn due(host: &Host, id: &str) -> Option<Entry> {
    host.databases.get(id)?;
    if !host.owned.has_direct_link(id) {
        return None;
    }
    let journal = paths::journals(&host.home, id, host.owned.default_id()).cursor_file;
    if journal.exists() {
        return None;
    }
    let row = host.owned.row_of(id)?;
    Entry::of_registry(&host.home, &row, false, host.sends_spool(), true).ok()
}

/// What the staged snapshot holds: its creation, and the last entry of each writer.
struct Staged {
    creation: SignedEntry,
    heads: Vec<(String, ReplayStreamHead)>,
}

/// Download the snapshot beside the store, keep the stream of this device, and mark the move
/// as begun. When the stream cannot be kept, the old store opens again.
pub(super) async fn prepare(
    host: &Host,
    entry: &Entry,
    link: &DirectLink,
    read: &DirectRead,
) -> Result<SelectedSnapshot, Stop> {
    let id = entry.id.as_str();
    if let Some(cause) = direct_change::refused(host, id).map_err(Stop::Failed)? {
        return Err(Stop::Waits(cause));
    }
    let staging = staging_of(&entry.folder);
    let selected = stage(link, read, &staging).await.map_err(Stop::Waits)?;
    // A change that began kept the stream already. The store is not the truth any more.
    if direct_change::has_begun(host, id).map_err(Stop::Failed)? {
        close(host, entry).await?;
    } else if entry.folder.join(LAYOUT_FILE).exists() {
        let staged = look(host, entry, link, &selected, &staging).await;
        let staged = staged.map_err(Stop::Waits)?;
        close(host, entry).await?;
        if let Err(cause) = Box::pin(keep(host, entry, link, staged)).await {
            tracing::warn!(target: "lastdbd::log_sync", %id, %cause, "a received database keeps its relay copy");
            let _ = std::fs::remove_dir_all(&staging);
            host.install(entry.clone()).await.map_err(Stop::Waits)?;
            let _ = direct_change::refuse(host, id, &cause);
            return Err(Stop::Waits(cause));
        }
    } else {
        direct_change::keep_nothing(host, id).map_err(Stop::Waits)?;
    }
    begin_before_first_open(&entry.folder)
        .map_err(|error| Stop::Waits(format!("the snapshot cannot move in: {error}")))?;
    Ok(selected)
}

/// Download the newest snapshot into `staging`. A failed download leaves nothing there.
async fn stage(
    link: &DirectLink,
    read: &DirectRead,
    staging: &Path,
) -> Result<SelectedSnapshot, String> {
    let (selected, _) = snapshot::select(&link.source(read), &link.database_id, &link.owner)
        .await?
        .ok_or(NO_SNAPSHOT)?;
    if staging.symlink_metadata().is_ok() {
        std::fs::remove_dir_all(staging)
            .map_err(|_| "cannot remove an unfinished direct R2 download")?;
    }
    let database = OwnedDatabase {
        database_id: link.database_id.clone(),
        creation_id: selected.latest.creation_id.clone(),
    };
    files::stage_with_key(
        read,
        &link.locator,
        &link.content_key,
        &database,
        &selected,
        staging,
    )
    .await?;
    Ok(selected)
}

/// Read the staged snapshot. No request and no write reaches it.
async fn look(
    host: &Host,
    entry: &Entry,
    link: &DirectLink,
    selected: &SelectedSnapshot,
    staging: &Path,
) -> Result<Staged, String> {
    let beside = Entry {
        folder: staging.to_owned(),
        captures: Captures::WhenSent { sent: false },
        may_be_new: false,
        ..entry.clone()
    };
    let database = databases::open(&host.home, &host.keypair, beside, true)
        .await
        .map_err(databases::OpenError::text)?;
    let found = async {
        let (id, owner) = (entry.id.as_str(), link.owner_node());
        let creation_id = &selected.latest.creation_id;
        let creation = staged_creation(&database.store, id, owner, creation_id).await?;
        let runtime = database.store.db_ops().native_runtime();
        let heads = runtime.stream_head_rows().await;
        let heads = heads.map_err(|error| error.to_string())?;
        Ok(Staged { creation, heads })
    }
    .await;
    shut(database, staging).await?;
    found
}

/// Keep the stream of this device out of the old store, which is closed to requests. It is
/// opened for this alone, so the stream holds every write that was accepted.
async fn keep(host: &Host, entry: &Entry, link: &DirectLink, staged: Staged) -> Result<(), String> {
    let database = databases::open(&host.home, &host.keypair, entry.clone(), true)
        .await
        .map_err(databases::OpenError::text)?;
    let kept = async {
        let client = RelayClient::for_host(host, &link.attachment_relay)?;
        let ctx = Ctx {
            host,
            target: Arc::new(SyncDatabase::of(host, &database, staged.creation)?),
        };
        let covered = staged
            .heads
            .iter()
            .find(|(name, _)| *name == ctx.own_stream);
        direct_change::keep_own(&ctx, covered.map(|(_, head)| head), &client).await
    }
    .await;
    shut(database, &entry.folder).await?;
    kept
}

/// Close the open store of `entry`. The database waits, and a later turn goes on.
async fn close(host: &Host, entry: &Entry) -> Result<(), Stop> {
    if host.databases.get(&entry.id).is_none() {
        return Ok(());
    }
    let Some(database) = host.databases.evict_held(&entry.id, CHANGES.to_owned()) else {
        return Ok(());
    };
    host.databases.wait(entry.clone(), CHANGES);
    shut(database, &entry.folder).await.map_err(Stop::Waits)
}

async fn shut(database: Arc<databases::Database>, folder: &Path) -> Result<(), String> {
    let closed = database.store.shutdown().await;
    closed.map_err(|error| error.to_string())?;
    drop(database);
    let folder = [folder.to_owned()];
    match tokio::task::spawn_blocking(move || released(&folder)).await {
        Ok(true) => Ok(()),
        _ => Err("its store is still in use".into()),
    }
}

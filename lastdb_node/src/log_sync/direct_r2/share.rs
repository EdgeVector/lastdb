//! Open a received database. A member and a public reader come through the same steps; a
//! node without an account also waits until a grant lets it read.

use std::io::Write as _;
use std::path::Path;
use std::sync::Arc;

use cloud_log_storage::OwnedDatabase;
use fold_db::storage::disk_pack::LAYOUT_FILE;

use super::reader::snapshot;
use super::{paths, public, read_origin, DirectRead, OwnerProgress};
use crate::host::cloud_sync::SnapshotState;
use crate::host::databases::Entry;
use crate::host::owned::ReadKey;
use crate::host::Host;
use crate::log_sync::personal::direct_snapshot::owner::record_selected;
use crate::log_sync::personal::direct_snapshot::{files, staged_creation, SelectedSnapshot};
use crate::log_sync::personal::{turn_lock, Ctx, SyncDatabase};
use crate::log_sync::waiting::Waited;

mod link;

pub(in crate::log_sync) use link::{is_given_direct_r2, DirectLink};

const NO_SNAPSHOT: &str = "waiting for a grant: direct R2 holds no snapshot this node may read";

/// Why a received database did not open.
enum Stop {
    /// A later turn tries again.
    Waits(String),
    /// What the owner published cannot be used.
    Failed(String),
}

/// Open one waiting received database, or return `None` when its files are not in R2.
pub(in crate::log_sync) async fn open_waiting(host: &Host, entry: &Entry) -> Option<Waited> {
    let id = entry.id.as_str();
    if !matches!(host.owned.row_of(id)?.read_key, ReadKey::Given { .. }) {
        return None;
    }
    let link = match DirectLink::from_registry(host, id) {
        Ok(link) => link,
        Err(error) => {
            host.databases
                .still_waits(id, format!("waiting for direct R2: {error}"));
            return Some(Waited::Failed(error));
        }
    };
    Some(match open(host, entry, &link).await {
        Ok(()) => {
            let _ = writeln!(
                std::io::stdout().lock(),
                "lastdbd: database {id} opens to requests"
            );
            Waited::Open
        }
        Err(Stop::Waits(cause)) => {
            host.databases
                .still_waits(id, format!("waiting for direct R2: {cause}"));
            Waited::Waits
        }
        Err(Stop::Failed(error)) => {
            host.databases.fail(id, error.clone());
            Waited::Failed(error)
        }
    })
}

async fn open(host: &Host, entry: &Entry, link: &DirectLink) -> Result<(), Stop> {
    let id = entry.id.as_str();
    let lock = turn_lock(&host.home, id);
    let _turn = lock.lock().await;
    let personal = host.owned.default_id();
    paths::ensure_dir(&host.home, id, personal).map_err(Stop::Waits)?;
    let journal = paths::journals(&host.home, id, personal).cursor_file;
    let read = read_origin()
        .and_then(|origin| DirectRead::new(&origin))
        .map_err(Stop::Waits)?;
    // The journal is written after the adoption, so a store without it never served a request.
    let staged = if entry.folder.join(LAYOUT_FILE).exists() && journal.exists() {
        None
    } else {
        Some(stage(host, link, &read, entry).await.map_err(Stop::Waits)?)
    };
    host.databases.hold(id);
    let installed = if staged.is_some() {
        Box::pin(host.install_restored(entry.clone())).await
    } else {
        Box::pin(host.install(entry.clone())).await
    };
    let finished = match installed {
        Ok(()) => Box::pin(finish(host, link, &read, staged.as_ref(), &journal)).await,
        Err(error) => Err(Stop::Failed(error)),
    };
    let Err(stop) = finished else {
        host.databases.release(id);
        return Ok(());
    };
    let (Stop::Waits(cause) | Stop::Failed(cause)) = &stop;
    if let Some(database) = host.databases.evict_held(id, cause.clone()) {
        let _ = database.store.shutdown().await;
    }
    match &stop {
        Stop::Waits(cause) => host.databases.wait(entry.clone(), cause),
        Stop::Failed(_) if staged.is_some() => {
            let _ = std::fs::remove_dir_all(&entry.folder);
        }
        Stop::Failed(_) => {}
    }
    Err(stop)
}

/// Download the newest snapshot into the folder of the database. A failed download leaves
/// no partial store, so a later turn can start again.
async fn stage(
    host: &Host,
    link: &DirectLink,
    read: &DirectRead,
    entry: &Entry,
) -> Result<(SelectedSnapshot, Option<String>, u64), String> {
    let signing_key = app_identity_crypto::SigningKey::from_bytes(&zeroize::Zeroizing::new(
        host.keypair.secret_key_bytes(),
    ));
    let (prefix, prefix_epoch) = match super::write::fetch_location_with(
        &link.attachment_relay,
        signing_key,
        &link.database_id,
    )
    .await
    {
        Ok(loc) => (loc.prefix, loc.prefix_epoch),
        Err(error) if error.is_forbidden() => return Err(NO_SNAPSHOT.into()),
        Err(error) => return Err(error.into()),
    };
    let (selected, _) = snapshot::select(
        &link.source_at(read, prefix.as_deref()),
        &link.database_id,
        &link.owner,
    )
    .await?
    .ok_or(NO_SNAPSHOT)?;
    if entry.folder.join(LAYOUT_FILE).exists() {
        std::fs::remove_dir_all(&entry.folder)
            .map_err(|_| "cannot remove an unfinished direct R2 download")?;
    }
    let database = OwnedDatabase {
        database_id: link.database_id.clone(),
        creation_id: selected.latest.creation_id.clone(),
    };
    files::stage_with_key_at(
        read,
        &link.locator,
        prefix.as_deref(),
        &link.content_key,
        &database,
        &selected,
        &entry.folder,
    )
    .await?;
    Ok((selected, prefix, prefix_epoch))
}

async fn finish(
    host: &Host,
    link: &DirectLink,
    read: &DirectRead,
    staged: Option<&(SelectedSnapshot, Option<String>, u64)>,
    journal: &Path,
) -> Result<(), Stop> {
    let id = link.database_id.as_str();
    let database = host
        .databases
        .get(id)
        .ok_or_else(|| Stop::Failed("its store is not open on this node".into()))?;
    if let Some((selected, prefix, prefix_epoch)) = staged {
        let creation = snapshot::adopt(&database.store, id, link.owner_node(), selected)
            .await
            .map_err(Stop::Failed)?;
        if let Some(author) = crate::database_author::of(&host.home, id) {
            author
                .bind_creation_entry(&creation)
                .map_err(Stop::Failed)?;
        }
        let mut progress = snapshot::progress(&selected.roster, &selected.manifest.cursors);
        progress.prefix.clone_from(prefix);
        progress.prefix_epoch = *prefix_epoch;
        progress.persist(journal).map_err(Stop::Failed)?;
        let relay = &link.attachment_relay;
        record_selected(host, id, relay, None, selected, SnapshotState::Installed);
    }
    let mut progress = OwnerProgress::load(journal).map_err(Stop::Failed)?;
    let creation = staged_creation(
        &database.store,
        id,
        link.owner_node(),
        &progress.creation_id,
    )
    .await
    .map_err(Stop::Failed)?;
    // A member of an enrolled home reads on in its own turns. Any other node opens
    // the database once the entries it read let it read.
    if !super::auto::unenrolled(&host.home) {
        return Ok(());
    }
    let ctx = Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, &database, creation).map_err(Stop::Failed)?),
        log: None,
    };
    Box::pin(public::catch_up_until_read(
        &ctx,
        link,
        read,
        &mut progress,
        journal,
    ))
    .await
    .map_err(Stop::Waits)
}

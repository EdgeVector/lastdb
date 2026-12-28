//! Open a received database. A member and a public reader come through the same steps; a
//! node without an account also waits until a grant lets it read.

use std::io::Write as _;
use std::path::Path;
use std::sync::Arc;

use fold_db::storage::disk_pack::LAYOUT_FILE;

use super::reader::snapshot;
use super::{paths, public, read_origin, DirectRead, OwnerProgress};
use crate::host::databases::Entry;
use crate::host::owned::ReadKey;
use crate::host::Host;
use crate::log_sync::personal::direct_snapshot::{staged_creation, SelectedSnapshot};
use crate::log_sync::personal::{direct_change, turn_lock, Ctx, SyncDatabase};
use crate::log_sync::waiting::Waited;

mod change;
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

/// The entry of a received database that a turn has to open first: it waits, or it still
/// holds what came through the relay log.
pub(in crate::log_sync) fn to_open(host: &Host, id: &str) -> Option<Entry> {
    host.databases
        .waiting_entry(id)
        .or_else(|| change::due(host, id))
}

/// Open one received database that [`to_open`] names, or return `None` when its files are not in R2.
pub(in crate::log_sync) async fn open_waiting(host: &Host, entry: &Entry) -> Option<Waited> {
    let id = entry.id.as_str();
    if !matches!(host.owned.row_of(id)?.read_key, ReadKey::Given { .. })
        || (!host.direct_r2 && !is_given_direct_r2(host, id))
    {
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
    let whole = entry.folder.join(LAYOUT_FILE).exists()
        && journal.exists()
        && !direct_change::has_begun(host, id).map_err(Stop::Failed)?;
    let staged = if whole {
        None
    } else {
        Some(Box::pin(change::prepare(host, entry, link, &read)).await?)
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
    if let Stop::Waits(cause) = &stop {
        host.databases.wait(entry.clone(), cause);
    }
    Err(stop)
}

async fn finish(
    host: &Host,
    link: &DirectLink,
    read: &DirectRead,
    staged: Option<&SelectedSnapshot>,
    journal: &Path,
) -> Result<(), Stop> {
    let id = link.database_id.as_str();
    let database = host
        .databases
        .get(id)
        .ok_or_else(|| Stop::Failed("its store is not open on this node".into()))?;
    if let Some(selected) = staged {
        let own = direct_change::kept(host, id).map_err(Stop::Failed)?;
        let creation = snapshot::adopt(&database.store, id, link.owner_node(), selected, own)
            .await
            .map_err(Stop::Failed)?;
        if let Some(author) = crate::database_author::of(&host.home, id) {
            author
                .bind_creation_entry(&creation)
                .map_err(Stop::Failed)?;
        }
        snapshot::progress(&selected.roster, &selected.manifest.cursors)
            .persist(journal)
            .map_err(Stop::Failed)?;
        let ctx = Ctx {
            host,
            target: Arc::new(SyncDatabase::of(host, &database, creation).map_err(Stop::Failed)?),
        };
        direct_change::adopted(&ctx).await.map_err(Stop::Failed)?;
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
    // An enrolled home reads on in its own turns. Any other node opens the database once the
    // entries it read let it read.
    if host.direct_r2 && !super::auto::unenrolled(&host.home) {
        return Ok(());
    }
    let ctx = Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, &database, creation).map_err(Stop::Failed)?),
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

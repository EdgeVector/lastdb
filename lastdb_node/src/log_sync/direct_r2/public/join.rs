//! First open of a public direct-R2 share: stage snapshot, adopt, persist cursors.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::Path;
use std::sync::Arc;

use cloud_log_storage::{SnapshotCursor, FIRST_BUNDLE_INDEX};
use fold_db::storage::disk_pack::LAYOUT_FILE;
use mutation_log::verify_creation;

use super::grant;
use super::link::PublicLink;
use super::{select, stage};
use crate::host::databases::Entry;
use crate::host::Host;
use crate::log_sync::direct_r2::{dev_read_origin, paths, DirectRead, OwnerProgress};
use crate::log_sync::personal::{cited, held_creation, turn_lock, Ctx, SyncDatabase};
use crate::log_sync::Waited;

const NO_PUBLIC: &str =
    "waiting for a grant: direct R2 holds no public snapshot this node may read";

/// Open a waiting Given database whose ShareLink carries `owner_locator`.
pub(in crate::log_sync) async fn open_waiting(host: &Host, database_id: &str) -> Waited {
    let link = match PublicLink::from_registry(host, database_id) {
        Ok(link) => link,
        Err(error) => {
            host.databases
                .still_waits(database_id, format!("waiting for direct R2: {error}"));
            return Waited::Waits;
        }
    };
    let Some(entry) = host.databases.waiting_entry(database_id) else {
        return match host.databases.get(database_id) {
            Some(_) => Waited::Open,
            None => Waited::Failed("its store is not open on this node".to_owned()),
        };
    };
    match prepare(host, &entry, &link).await {
        Ok(()) => {
            let _ = writeln!(
                std::io::stdout().lock(),
                "lastdbd: database {database_id} opens to requests"
            );
            Waited::Open
        }
        Err(JoinFail::Waits(cause)) => {
            host.databases.still_waits(database_id, cause);
            Waited::Waits
        }
        Err(JoinFail::Failed(error)) => {
            host.databases.fail(database_id, error.clone());
            Waited::Failed(error)
        }
    }
}

enum JoinFail {
    Waits(String),
    Failed(String),
}

async fn prepare(host: &Host, entry: &Entry, link: &PublicLink) -> Result<(), JoinFail> {
    let database_id = entry.id.as_str();
    let lock = turn_lock(&host.home, database_id);
    let _turn = lock.lock().await;
    if entry.folder.join(LAYOUT_FILE).exists() {
        return resume(host, entry, link).await;
    }
    let origin = dev_read_origin().map_err(JoinFail::Waits)?;
    let read = DirectRead::new(&origin).map_err(JoinFail::Waits)?;
    let selected = select::select(&read, link)
        .await
        .map_err(JoinFail::Waits)?
        .ok_or_else(|| JoinFail::Waits(NO_PUBLIC.to_owned()))?;
    stage::into_dir(&read, link, &selected, &entry.folder)
        .await
        .map_err(JoinFail::Failed)?;
    host.databases.hold(database_id);
    if let Err(error) = host.install_restored(entry.clone()).await {
        let _ = std::fs::remove_dir_all(&entry.folder);
        host.databases.release(database_id);
        return Err(JoinFail::Failed(error));
    }
    let finished = adopt(host, link, &selected).await;
    if let Err(error) = finished {
        if let Some(database) = host.databases.evict_held(database_id, error.clone()) {
            let _ = database.store.shutdown().await;
        }
        let _ = std::fs::remove_dir_all(&entry.folder);
        return Err(JoinFail::Failed(error));
    }
    host.databases.release(database_id);
    Ok(())
}

async fn resume(host: &Host, entry: &Entry, link: &PublicLink) -> Result<(), JoinFail> {
    let database_id = entry.id.as_str();
    if host.databases.get(database_id).is_some() {
        return Ok(());
    }
    host.databases.hold(database_id);
    if let Err(error) = host.install(entry.clone()).await {
        host.databases.release(database_id);
        return Err(JoinFail::Failed(error));
    }
    let database = host
        .databases
        .get(database_id)
        .ok_or_else(|| JoinFail::Failed("its store is not open on this node".to_owned()))?;
    let creation = cited::creation(&database.store)
        .await
        .map_err(JoinFail::Failed)?
        .ok_or_else(|| JoinFail::Failed("direct R2 public store has no signed creation".into()))?;
    verify_creation(
        &mutation_log::DatabaseId::from_hex(database_id)
            .map_err(|_| JoinFail::Failed("database id is not hex".into()))?,
        &creation,
    )
    .map_err(|_| JoinFail::Failed("direct R2 public store has an invalid creation".into()))?;
    if creation.header().signer.to_hex() != link.owner_hex {
        return Err(JoinFail::Failed(
            "direct R2 public store creation does not name the link owner".into(),
        ));
    }
    grant::require_public_read(&database.store)
        .await
        .map_err(JoinFail::Waits)?;
    ensure_progress(host, link, &creation.id().to_hex()).map_err(JoinFail::Failed)?;
    host.databases.release(database_id);
    Ok(())
}

async fn adopt(
    host: &Host,
    link: &PublicLink,
    selected: &select::SelectedSnapshot,
) -> Result<(), String> {
    let database = host
        .databases
        .get(&link.database_id)
        .ok_or("direct R2 public staged store is not open")?;
    let creation = cited::creation(&database.store)
        .await?
        .ok_or("direct R2 public staged store has no signed creation")?;
    let verified = verify_creation(
        &mutation_log::DatabaseId::from_hex(&link.database_id)
            .map_err(|_| "database id is not hex")?,
        &creation,
    )
    .map_err(|_| "direct R2 public staged store has an invalid creation")?;
    if verified.owner.to_hex() != link.owner_hex
        || creation.id().to_hex() != selected.latest.creation_id
    {
        return Err("direct R2 public staged store does not belong to the link creation".into());
    }
    let runtime = database.store.db_ops().native_runtime();
    let heads = runtime
        .stream_head_rows()
        .await
        .map_err(|error| error.to_string())?;
    let positions = crate::log_sync::personal::direct_snapshot::native_positions(
        &selected.manifest,
        &selected.roster,
        link.owner_node()?,
        &heads,
    )?;
    let floor = positions
        .iter()
        .map(|position| position.time)
        .max()
        .unwrap_or(0)
        .max(creation.header().time_ms);
    runtime
        .adopt_restored_snapshot(None)
        .await
        .map_err(|error| error.to_string())?;
    database
        .store
        .mutation_manager()
        .seed_restored_author_clock(floor, None)
        .await
        .map_err(|error| error.to_string())?;
    database
        .store
        .schema_manager()
        .recover_blocked_schemas()
        .await
        .map_err(|error| error.to_string())?;
    cited::keep_creation(&database.store, &creation).await?;
    if let Some(author) = crate::database_author::of(&host.home, &link.database_id) {
        author.bind_creation_entry(&creation)?;
    }
    grant::require_public_read(&database.store).await?;
    // Build a Ctx so later turns share the same identities; drop it after binding.
    let _ctx = Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, &database, creation)?),
    };
    let progress = progress_of(selected)?;
    persist_progress(host, &link.database_id, &progress)?;
    let _ = held_creation(host, &database).await?;
    Ok(())
}

fn progress_of(selected: &select::SelectedSnapshot) -> Result<OwnerProgress, String> {
    let mut streams: BTreeMap<_, _> = selected
        .manifest
        .cursors
        .iter()
        .map(|cursor| (cursor.stream.clone(), cursor.clone()))
        .collect();
    for stream in &selected.roster.streams {
        if streams.contains_key(&stream.stream) {
            continue;
        }
        streams.insert(
            stream.stream.clone(),
            SnapshotCursor {
                stream: stream.stream.clone(),
                next_bundle_index: FIRST_BUNDLE_INDEX,
                next_mutation_seq: stream.first_mutation_seq,
                last_entry_id: None,
            },
        );
    }
    Ok(OwnerProgress {
        creation_id: selected.latest.creation_id.clone(),
        generation: selected.latest.generation.clone(),
        streams,
    })
}

fn persist_progress(
    host: &Host,
    database_id: &str,
    progress: &OwnerProgress,
) -> Result<(), String> {
    let personal = host.owned.default_id();
    paths::ensure_dir(&host.home, database_id, personal)?;
    let cursor = paths::journals(&host.home, database_id, personal).cursor_file;
    progress.persist(&cursor)
}

fn ensure_progress(host: &Host, link: &PublicLink, creation_id: &str) -> Result<(), String> {
    let personal = host.owned.default_id();
    paths::ensure_dir(&host.home, &link.database_id, personal)?;
    let cursor = paths::journals(&host.home, &link.database_id, personal).cursor_file;
    if Path::new(&cursor).exists() {
        let held = OwnerProgress::load(&cursor)?;
        if held.creation_id != creation_id {
            return Err("direct R2 public progress belongs to another creation".into());
        }
        return Ok(());
    }
    // Resume without a journal: start at the beginning of every known owner stream
    // after a one-shot roster fetch on the next turn.
    let progress = OwnerProgress {
        creation_id: creation_id.to_owned(),
        generation: String::new(),
        streams: BTreeMap::new(),
    };
    progress.persist(&cursor)
}

//! Enroll one owned database into direct-R2: genesis or restored writer, then inventory.

use std::path::{Path, PathBuf};

use app_identity_crypto::{hex_lower, SigningKey};
use cloud_log_storage::{OwnedDatabase, RegisteredStream, StreamRegistry};
use mutation_log::{DatabaseId, SignedEntry};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::{
    inventory, paths, persist_new, DevDriver, DevDriverConfig, DevPaths, DevSchedule, DirectRead,
    DirectWriter, OwnerProgress,
};
use crate::host::{cloud_sync::SnapshotState, databases::KeySource, Host};
use crate::log_sync::{personal, relay::RelayClient};

fn exists(path: &Path) -> Result<bool, String> {
    match path.symlink_metadata() {
        Ok(meta) if crate::offline_home::is_private_file(&meta) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        _ => Err("cannot verify private direct R2 state".into()),
    }
}

pub(super) async fn local_owner(
    host: &Host,
    id: &str,
) -> Result<(SignedEntry, RegisteredStream), String> {
    let db = host
        .databases
        .find(id)
        .ok_or("missing direct R2 database")?
        .map_err(|_| "unavailable direct R2 database")?;
    if !host.databases.is_serving(&db)
        || db.is_shared()
        || !matches!(db.keys, KeySource::SeedAndId)
        || !db.store.db_ops().native_runtime().captures_accepted()
    {
        return Err("direct R2 requires a captured, unshared owner database".into());
    }
    let author = crate::database_author::of(&host.home, id).ok_or("missing local author")?;
    let identity = author.identity();
    let creation = personal::held_creation(host, &db)
        .await?
        .ok_or("missing signed creation")?;
    let database = DatabaseId::from_hex(id).map_err(|_| "invalid direct R2 database")?;
    let verified = mutation_log::verify_creation(&database, &creation)
        .map_err(|_| "invalid direct R2 creation")?;
    if verified.owner != identity.signer
        || verified.owner.as_bytes() != &host.keypair.public_key_bytes()
    {
        return Err("direct R2 requires the owner signer".into());
    }
    personal::cited::keep_creation(&db.store, &creation).await?;
    if crate::database_creation::persisted(&db.store)
        .await?
        .as_ref()
        .map(SignedEntry::id)
        != Some(creation.id())
    {
        return Err("direct R2 creation changed".into());
    }
    Ok((
        creation,
        RegisteredStream {
            signer: identity.signer.to_hex(),
            stream: identity.stream.to_hex(),
            first_mutation_seq: 1,
            stream_kind: cloud_log_storage::BundleKind::Direct,
        },
    ))
}

fn progress(
    paths: &DevPaths,
    creation_id: String,
    can_start: bool,
) -> Result<OwnerProgress, String> {
    if exists(&paths.cursor_file)? {
        let prior = OwnerProgress::load(&paths.cursor_file)?;
        if prior.creation_id != creation_id || !relay_protocol::is_hex64(&prior.generation) {
            return Err("direct R2 progress belongs to a different baseline".into());
        }
        return Ok(prior);
    }
    if !can_start || exists(&paths.bundle_journal)? || exists(&paths.metadata_journal)? {
        return Err("direct R2 progress missing for an existing home".into());
    }
    let first = OwnerProgress {
        creation_id,
        generation: hex_lower(&rand::random::<[u8; 32]>()),
        streams: std::collections::BTreeMap::new(),
    };
    first.persist(&paths.cursor_file)?;
    Ok(first)
}

fn ready(path: &Path, expected: &str) -> Result<bool, String> {
    let Some(raw) = crate::offline_home::read_private_named(
        path,
        66,
        "cannot verify direct R2 readiness",
        "oversized direct R2 readiness",
    )?
    else {
        return Ok(false);
    };
    if serde_json::from_slice::<String>(&raw).ok().as_deref() != Some(expected) {
        return Err("direct R2 device or enrollment changed".into());
    }
    Ok(true)
}

async fn confirm_creation(
    host: &Host,
    relay: &str,
    id: &str,
    creation: &SignedEntry,
) -> Result<(), String> {
    let client = RelayClient::for_host(host, relay)
        .map_err(|_| "cannot open the signed DEV relay client")?;
    match client.append(id, std::slice::from_ref(creation)).await {
        Ok((1, 0) | (0, 1)) => Ok(()),
        Err(error)
            if crate::host::cloud_sync::is_payment_refusal(&error)
                || personal::is_retired(&error) =>
        {
            Err(personal::normalize_error(&error))
        }
        _ => Err("relay did not confirm the signed database creation".into()),
    }
}

fn navigation_path(cursor: &Path) -> PathBuf {
    PathBuf::from(format!("{}.navigation", cursor.display()))
}

fn first_roster(progress: &OwnerProgress, writer_row: &RegisteredStream) -> StreamRegistry {
    StreamRegistry {
        creation_id: progress.creation_id.clone(),
        generation: progress.generation.clone(),
        revision: 1,
        streams: vec![writer_row.clone()],
    }
}

/// Stage the first snapshot of an owned database that never enrolled, with no network.
///
/// The first snapshot holds no local write, and a write is sent only after enrollment. So the
/// cut must exist before the first write: afterwards neither could happen. Enrollment then
/// publishes the staged journal, and the writes follow it as bundles.
///
/// Creation and the sync task can both get here for one new database. The lock makes them
/// agree on one generation: the second one finds the journal of the first.
async fn stage_first(host: &Host, id: &str) -> Result<(), String> {
    static STAGING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _staging = STAGING.lock().await;
    let personal = host.owned.default_id();
    paths::ensure_dir(&host.home, id, personal)?;
    let paths = paths::journals(&host.home, id, personal);
    let journal = paths::genesis(&host.home, id, personal);
    for started in [
        &journal,
        &paths::ready(&host.home, id, personal),
        &paths::registration(&host.home, id, personal),
        &navigation_path(&paths.cursor_file),
        &paths.bundle_journal,
        &paths.metadata_journal,
    ] {
        if exists(started)? {
            return Ok(());
        }
    }
    let (creation, writer_row) = local_owner(host, id).await?;
    let progress = progress(&paths, creation.id().to_hex(), true)?;
    if !progress.streams.is_empty() {
        // A restored database continues from the snapshot it came from.
        return Ok(());
    }
    let roster = first_roster(&progress, &writer_row);
    personal::direct_snapshot::owner::stage(host, id, &roster, &paths, &journal)
        .await
        .map(drop)
}

/// Stage the first snapshot before the caller can write. Another database can hold the one
/// native snapshot slot for a moment, so a refusal is tried again while nothing is written.
/// A failure leaves the database usable on this device, and its enrollment reports the reason.
pub(crate) async fn stage_before_writes(host: &Host, id: &str) {
    const TRIES: u32 = 50;
    for attempt in 1..=TRIES {
        let Err(error) = stage_first(host, id).await else {
            return;
        };
        let written = host.databases.get(id).is_none_or(|database| {
            let status = database.store.db_ops().native_runtime().accepted_status();
            status.head != status.acked
        });
        if written || attempt == TRIES {
            super::metrics::trace::failure("first snapshot", &error);
            tracing::warn!(target: "lastdbd::log_sync", %error, "the first direct R2 snapshot was not staged");
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Enroll one owned database and return its driver.
pub(super) async fn one(
    host: &Host,
    relay: &str,
    id: &str,
    personal: &str,
    signing_key: &SigningKey,
    read: &DirectRead,
    write: &DirectWriter,
) -> Result<DevDriver, String> {
    paths::ensure_dir(&host.home, id, personal)?;
    let (creation, writer_row) = local_owner(host, id).await?;
    let paths = paths::journals(&host.home, id, personal);
    let journal = paths::genesis(&host.home, id, personal);
    let marker = paths::ready(&host.home, id, personal);
    let registration = paths::registration(&host.home, id, personal);
    if exists(&paths.metadata_journal)? {
        return Err("direct R2 node refuses a pending legacy metadata upload".into());
    }
    stage_first(host, id).await?;
    let can_start = !exists(&marker)?
        && !exists(&journal)?
        && !exists(&registration)?
        && !exists(&navigation_path(&paths.cursor_file))?;
    let progress = progress(&paths, creation.id().to_hex(), can_start)?;
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    if !exists(&marker)? {
        confirm_creation(host, relay, id, &creation).await?;
    }
    let read_origin = read.configured_origin().to_owned();
    let encoded = serde_json::to_vec(&(
        id,
        &writer_row,
        &progress.creation_id,
        &progress.generation,
        relay,
        &read_origin,
    ))
    .map_err(|_| "cannot bind direct R2 enrollment")?;
    let tag = hex_lower(&Sha256::digest(encoded));
    let enrolled = ready(&marker, &tag)?;
    let restored = !progress.streams.is_empty();
    let owned = OwnedDatabase {
        database_id: id.to_owned(),
        creation_id: progress.creation_id.clone(),
    };
    if !enrolled {
        publish_baseline(Baseline {
            host,
            id,
            paths: &paths,
            journal: &journal,
            progress: &progress,
            writer_row: &writer_row,
            restored,
            owned: &owned,
            read,
            write,
        })
        .await?;
    }
    let mut driver = DevDriver::open(DevDriverConfig {
        database_id: id.to_owned(),
        read: DirectRead::new(&read_origin)?,
        write: DirectWriter::new(relay, signing_key.clone())?,
        attachment_relay: relay.to_owned(),
        paths,
        schedule: DevSchedule::default(),
        signing_key: signing_key.clone(),
        content_key: *crate::host::owned::content_encryption_key(&seed, id)?,
        owner_verify: None,
        shared: false,
    })?;
    if enrolled {
        driver.resume_writer(writer_row);
    } else {
        driver.admit_writer(writer_row, restored).await?;
        if restored {
            inventory::ensure_listed(host, read, write, &owned).await?;
        }
        if !persist_new(&marker, &hex_lower(&rand::random::<[u8; 32]>()), &tag)? {
            return Err("direct R2 enrollment appeared concurrently".into());
        }
    }
    mark_snapshot(host, id, exists(&journal)?, exists(&registration)?)?;
    Ok(driver)
}

struct Baseline<'a> {
    host: &'a Host,
    id: &'a str,
    paths: &'a DevPaths,
    journal: &'a Path,
    progress: &'a OwnerProgress,
    writer_row: &'a RegisteredStream,
    restored: bool,
    owned: &'a OwnedDatabase,
    read: &'a DirectRead,
    write: &'a DirectWriter,
}

async fn publish_baseline(base: Baseline<'_>) -> Result<(), String> {
    if exists(&base.paths.bundle_journal)? || (base.restored && exists(base.journal)?) {
        return Err("incomplete direct R2 enrollment with outstanding work".into());
    }
    if base.restored {
        if base.progress.streams.contains_key(&base.writer_row.stream) {
            return Err("restored direct R2 owner reused a writer stream".into());
        }
        return Ok(());
    }
    let roster = first_roster(base.progress, base.writer_row);
    let staged = personal::direct_snapshot::owner::stage(
        base.host,
        base.id,
        &roster,
        base.paths,
        base.journal,
    )
    .await?;
    staged.publish(base.write, base.read).await?;
    inventory::ensure_listed(base.host, base.read, base.write, base.owned).await?;
    Ok(())
}

fn mark_snapshot(host: &Host, id: &str, initial: bool, registered: bool) -> Result<(), String> {
    if initial == registered {
        return Ok(());
    }
    let state = if initial {
        SnapshotState::Published
    } else {
        SnapshotState::Installed
    };
    host.cloud_sync.mark_snapshot(id, state, None);
    Ok(())
}

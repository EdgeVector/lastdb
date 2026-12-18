//! Direct sync for the owned database of a connected DEV home.
//! The host lock excludes another daemon. Setup finishes before socket writes.

use super::{
    persist_new, DevDriver, DevDriverConfig, DevPaths, DevSchedule, DirectRead, DirectWriter,
    OwnerProgress,
};
use crate::host::{cloud_sync::SnapshotState, databases::KeySource, Host};
use crate::log_sync::{personal, relay::RelayClient};
use app_identity_crypto::{hex_lower, SigningKey};
use mutation_log::{DatabaseId, SignedEntry};
use relay_protocol::r2_sync::{RegisteredStream, StreamRegistry};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::{atomic::AtomicBool, Arc};
use zeroize::Zeroizing;

mod turns;

const READ_ORIGIN: &str = "https://sync-dev.lastdb.com";

fn exists(path: &Path) -> Result<bool, String> {
    match path.symlink_metadata() {
        Ok(meta) if crate::offline_home::is_private_file(&meta) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        _ => Err("cannot verify private direct R2 state".into()),
    }
}

async fn local_owner(host: &Host, id: &str) -> Result<(SignedEntry, RegisteredStream), String> {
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
    let writer = RegisteredStream {
        signer: identity.signer.to_hex(),
        stream: identity.stream.to_hex(),
        first_mutation_seq: 1,
    };
    Ok((creation, writer))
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

// Persist only a digest. It binds readiness to this stream, native creation,
// generation and authorized endpoints, independently of the mutable cursor.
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

/// Resolve the target after confirming creation and pin it before publication.
pub(crate) async fn prepare(host: &Host, relay: &str) -> Result<DevDriver, String> {
    if !turns::connected(host, relay) {
        return Err("direct R2 requires an active DEV connection for this home".into());
    }
    let id = host.owned.default_id();
    let (creation, writer) = local_owner(host, id).await?;
    let home = &host.home;
    let paths = DevPaths {
        bundle_journal: home.join("direct-r2-bundle.json"),
        cursor_file: home.join("direct-r2-progress.json"),
        metadata_journal: home.join("direct-r2-metadata.json"),
    };
    let journal = home.join("direct-r2-genesis.json");
    let marker = home.join("direct-r2-ready.json");
    if exists(&paths.metadata_journal)? {
        return Err("direct R2 node refuses a pending legacy metadata upload".into());
    }
    let can_start = !exists(&marker)?
        && !exists(&journal)?
        && !exists(&home.join("direct-r2-registration.json"))?
        && !exists(&home.join("direct-r2-progress.json.navigation"))?;
    let progress = progress(&paths, creation.id().to_hex(), can_start)?;
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    let signing_key = SigningKey::from_bytes(&seed);
    let has_ready = exists(&marker)?;
    if !has_ready {
        confirm_creation(host, relay, id, &creation).await?;
    }
    let target = super::startup::resolve_target(home, relay, id, &signing_key, has_ready).await?;
    let bucket = target.bucket();
    let encoded = serde_json::to_vec(&(
        id,
        &writer,
        &progress.creation_id,
        &progress.generation,
        relay,
        &bucket,
        READ_ORIGIN,
    ))
    .map_err(|_| "cannot bind direct R2 enrollment")?;
    let tag = hex_lower(&Sha256::digest(encoded));
    let enrolled = ready(&marker, &tag)?;
    super::startup::pin_target(home, &target)?;
    let write = DirectWriter::new(relay, &bucket, signing_key.clone())?;
    let read = DirectRead::new(READ_ORIGIN)?;
    let restored = !progress.streams.is_empty();
    if !enrolled {
        if exists(&paths.bundle_journal)? || (restored && exists(&journal)?) {
            return Err("incomplete direct R2 enrollment with outstanding work".into());
        }
        if restored {
            if progress.streams.contains_key(&writer.stream) {
                return Err("restored direct R2 owner reused a writer stream".into());
            }
        } else {
            let roster = StreamRegistry {
                creation_id: progress.creation_id,
                generation: progress.generation,
                revision: 1,
                streams: vec![writer.clone()],
            };
            let staged =
                personal::direct_snapshot::owner::stage(host, id, &roster, &paths, &journal)
                    .await?;
            staged.publish(&write, &read).await?;
        }
    }
    let mut driver = DevDriver::open(DevDriverConfig {
        database_id: id.to_owned(),
        read,
        write,
        attachment_relay: relay.to_owned(),
        paths,
        schedule: DevSchedule::default(),
        signing_key,
        content_key: *crate::host::owned::content_encryption_key(&seed, id)?,
    })?;
    if enrolled {
        driver.resume_writer(writer);
    } else {
        driver.admit_writer(writer, restored).await?;
        if !persist_new(&marker, &hex_lower(&rand::random::<[u8; 32]>()), &tag)? {
            return Err("direct R2 enrollment appeared concurrently".into());
        }
    }
    // A ready home was published from its retained initial cut or installed
    // from R2 and registered as a fresh writer. Do not infer either from
    // the current remote pointer, which can advance independently.
    let initial = exists(&journal)?;
    let registered = exists(&home.join("direct-r2-registration.json"))?;
    if initial != registered {
        let state = if initial {
            SnapshotState::Published
        } else {
            SnapshotState::Installed
        };
        host.cloud_sync.mark_snapshot(id, state, None);
    }
    Ok(driver)
}

pub(crate) async fn serve(
    host: Arc<Host>,
    stop: Arc<AtomicBool>,
    driver: DevDriver,
) -> Result<(), String> {
    turns::run(&host, &stop, driver).await
}

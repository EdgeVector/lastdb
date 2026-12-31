//! Enroll one owned database into direct-R2: genesis or restored writer, then inventory.

use std::path::{Path, PathBuf};

use app_identity_crypto::{hex_lower, SigningKey};
use cloud_log_storage::{OwnedDatabase, RegisteredStream};
use mutation_log::{DatabaseId, SignedEntry};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::{
    inventory, paths, persist_new, DevDriver, DevDriverConfig, DevPaths, DevSchedule, DirectRead,
    DirectWriter, OwnerProgress,
};
use crate::host::{cloud_sync::SnapshotState, databases::KeySource, Host};
use crate::log_sync::personal::direct_snapshot::owner::{first_generation, First};
use crate::log_sync::personal::direct_turn::write_progress;
use crate::log_sync::{direct_r2::texts, personal};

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
        || !matches!(db.keys, KeySource::SeedAndId)
        || !db.store.db_ops().native_runtime().captures_accepted()
    {
        return Err("direct R2 requires a captured database of this owner".into());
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
    let generation = hex_lower(&rand::random::<[u8; 32]>());
    let first = OwnerProgress {
        creation_id,
        prefix: Some(generation.clone()),
        prefix_epoch: 1,
        generation,
        streams: std::collections::BTreeMap::new(),
        ends: std::collections::BTreeMap::new(),
    };
    first.persist(&paths.cursor_file)?;
    Ok(first)
}

/// What the ready marker of an enrolled database binds.
struct Binding<'a> {
    id: &'a str,
    writer: &'a RegisteredStream,
    creation: &'a str,
    relay: &'a str,
    read_origin: &'a str,
}

impl Binding<'_> {
    fn tag(&self) -> Result<String, String> {
        digest(&(
            self.id,
            self.writer,
            self.creation,
            self.relay,
            self.read_origin,
        ))
    }

    /// The tag of a marker from before a log could move to another prefix. It names the
    /// generation that the database was enrolled with.
    fn old_tag(&self, generation: &str) -> Result<String, String> {
        digest(&(
            self.id,
            self.writer,
            self.creation,
            generation,
            self.relay,
            self.read_origin,
        ))
    }
}

fn digest(value: &impl serde::Serialize) -> Result<String, String> {
    let encoded = serde_json::to_vec(value).map_err(|_| "cannot bind direct R2 enrollment")?;
    Ok(hex_lower(&Sha256::digest(encoded)))
}

/// Whether the marker at `path` says that this database is enrolled. An old marker is written
/// again with the present tag, because a move to another prefix changes `generation`. One that
/// outlived such a move is checked against the generation of the first snapshot in `journal`.
fn ready(
    path: &Path,
    binding: &Binding<'_>,
    generation: &str,
    journal: &Path,
) -> Result<bool, String> {
    let Some(raw) = crate::offline_home::read_private_named(
        path,
        66,
        "cannot verify direct R2 readiness",
        "oversized direct R2 readiness",
    )?
    else {
        return Ok(false);
    };
    let held = serde_json::from_slice::<String>(&raw).ok();
    let held = held.ok_or("direct R2 device or enrollment changed")?;
    let tag = binding.tag()?;
    if held == tag {
        return Ok(true);
    }
    let known = held == binding.old_tag(generation)?
        || match first_generation(journal)? {
            Some(first) => held == binding.old_tag(&first)?,
            None => false,
        };
    if !known {
        return Err("direct R2 device or enrollment changed".into());
    }
    let marker = serde_json::to_vec(&tag).map_err(|_| "cannot bind direct R2 enrollment")?;
    write_progress(path, &marker)?;
    Ok(true)
}

/// The service must hold the signed creation before it admits the first upload.
async fn confirm_creation(
    write: &DirectWriter,
    id: &str,
    creation: &SignedEntry,
) -> Result<(), String> {
    match write.create_database(id, creation).await {
        Ok(()) => Ok(()),
        Err(error) if error.is_retired() => Err(personal::RETIRED_MESSAGE.to_owned()),
        // A service that gave no answer is reported as offline.
        Err(error)
            if error.is_payment() || error == texts::NO_ADMISSION || error == texts::NO_REPLY =>
        {
            Err(error.into())
        }
        _ => Err("relay did not confirm the signed database creation".into()),
    }
}

fn navigation_path(cursor: &Path) -> PathBuf {
    PathBuf::from(format!("{}.navigation", cursor.display()))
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
    let can_start = !exists(&marker)?
        && !exists(&journal)?
        && !exists(&registration)?
        && !exists(&navigation_path(&paths.cursor_file))?;
    let progress = progress(&paths, creation.id().to_hex(), can_start)?;
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    if !exists(&marker)? {
        confirm_creation(write, id, &creation).await?;
    }
    let read_origin = read.configured_origin().to_owned();
    let binding = Binding {
        id,
        writer: &writer_row,
        creation: &progress.creation_id,
        relay,
        read_origin: &read_origin,
    };
    let tag = binding.tag()?;
    let enrolled = ready(&marker, &binding, &progress.generation, &journal)?;
    // A restored database starts with the cursors of other writers, never with its own.
    // It may have moved to a newer prefix before it was enrolled.
    let moved = exists(&paths::tail_for_cursor(&paths.cursor_file))?;
    let restored = (moved || !progress.streams.is_empty())
        && !progress.streams.contains_key(&writer_row.stream);
    let owned = OwnedDatabase {
        database_id: id.to_owned(),
        creation_id: progress.creation_id.clone(),
    };
    if !enrolled {
        if exists(&paths.bundle_journal)? || (restored && exists(&journal)?) {
            return Err("incomplete direct R2 enrollment with outstanding work".into());
        }
        if !restored {
            let first = First {
                host,
                id,
                read,
                write,
                relay,
                paths: &paths,
                journal: &journal,
                registration: &registration,
                progress: &progress,
                writer: &writer_row,
            };
            first.publish().await?.persist(&paths.cursor_file)?;
            inventory::ensure_listed(host, read, write, &owned).await?;
        }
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
        driver.admit_writer(host, writer_row, restored).await?;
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

fn mark_snapshot(host: &Host, id: &str, initial: bool, registered: bool) -> Result<(), String> {
    let state = if initial {
        SnapshotState::Published
    } else if registered {
        SnapshotState::Installed
    } else {
        return Ok(());
    };
    if let Some(snapshot) = crate::log_sync::known_snapshot(&host.home, id) {
        host.cloud_sync.record_snapshot(id, snapshot);
    }
    host.cloud_sync.mark_snapshot(id, state, None);
    Ok(())
}

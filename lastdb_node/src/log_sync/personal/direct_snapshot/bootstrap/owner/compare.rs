//! Benchmark only: run the relay path and Direct Sync over the same synthetic database.
//!
//! The export re-wraps the signed entries and the native cut of one relay database as Direct
//! Sync objects in a local folder. Each measured step then calls the shipping code of its path.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use app_identity_crypto::{hex_lower, SigningKey};
use cloud_log_storage::{
    open_object, seal_object, BundleIndex, ObjectKey, OwnedDatabase, OwnerInventory,
    RegisteredStream, SnapshotCursor, StreamRegistry, FIRST_BUNDLE_INDEX,
};
use futures::StreamExt;
use serde_json::{json, Value};
use zeroize::Zeroizing;

use super::super::super::db_key;
use super::{persist_progress, replay_owned, stage_owned_snapshots, SnapshotScope};
use crate::host::{owned, Host};
use crate::log_sync::direct_r2::reader::{cursor_of, save_progress};
use crate::log_sync::direct_r2::{
    capture_owner_snapshot, DirectRead, DirectWriter, Fetch, OwnerProgress, OwnerTurn,
};
use crate::log_sync::personal::{database, incoming, restore, Ctx, SyncDatabase};
use crate::log_sync::relay::RelayClient;
use crate::log_sync::stream_reader::StreamReader;

const NO_WRITES: &str = "https://127.0.0.1";

fn millis(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

fn seed_of(home: &Path) -> Result<Zeroizing<[u8; 32]>, String> {
    let seed = crate::offline_home::read_home_identity_seed(home)?.ok_or("no identity")?;
    Ok(Zeroizing::new(*seed))
}

async fn context<'a>(host: &'a Host) -> Result<Ctx<'a>, String> {
    let held = restore::opened(host, host.owned.default_id()).await?;
    let creation = database::held_creation(host, &held)
        .await?
        .ok_or("no creation")?;
    Ok(Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, &held, creation)?),
    })
}

fn put(out: &Path, key: &ObjectKey, bytes: &[u8]) -> Result<(), String> {
    let path = out.join("objects").join(key.as_str());
    let parent = path.parent().ok_or("no parent")?;
    std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    std::fs::write(path, bytes).map_err(|e| e.to_string())
}

fn save(path: &Path, value: &impl serde::Serialize) -> Result<(), String> {
    let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    std::fs::write(path, bytes).map_err(|e| e.to_string())
}

fn load<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    serde_json::from_slice(&bytes).map_err(|e| e.to_string())
}

/// Write the current state of a stopped, uploaded home as a Direct Sync snapshot.
///
/// # Errors
/// Refuses a home with unsent writes and any invalid object.
pub async fn export_base(home: &Path, out: &Path) -> Result<Value, String> {
    let seed = seed_of(home)?;
    let host = Host::boot_for_restore(home).await?;
    let result = write_base(&host, &seed, out).await;
    host.shutdown_databases().await?;
    result
}

async fn write_base(host: &Host, seed: &[u8; 32], out: &Path) -> Result<Value, String> {
    let ctx = context(host).await?;
    let head = ctx.own_head().await?;
    let roster = StreamRegistry {
        creation_id: ctx.creation_entry_id.to_hex(),
        generation: hex_lower(&rand::random::<[u8; 32]>()),
        revision: 1,
        streams: vec![RegisteredStream {
            signer: ctx.identity.signer.to_hex(),
            stream: ctx.device_hex.clone(),
            first_mutation_seq: 1,
        }],
    };
    let mut progress = OwnerProgress {
        creation_id: roster.creation_id.clone(),
        generation: roster.generation.clone(),
        streams: std::collections::BTreeMap::new(),
    };
    if let Some(head) = &head {
        progress.streams.insert(
            ctx.device_hex.clone(),
            SnapshotCursor {
                stream: ctx.device_hex.clone(),
                next_bundle_index: BundleIndex::new(FIRST_BUNDLE_INDEX.get() + 1)
                    .ok_or("bad index")?,
                next_mutation_seq: head.seq + 1,
                last_entry_id: Some(head.hash.clone()),
            },
        );
    }
    let cursor = out.join("progress.json");
    progress.persist(&cursor)?;
    save(&out.join("roster.json"), &roster)?;
    let pending = out.join("no-pending-upload");
    let id = ctx.database_id.clone();
    let mut cut = None;
    for _ in 0..50 {
        cut = capture_owner_snapshot(host, &id, &roster, &cursor, &pending, 1).await?;
        if cut.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let cut = cut.ok_or("the database never settled for a snapshot")?;
    let scope = SnapshotScope::from_seed(seed);
    let owned = OwnedDatabase {
        database_id: id.clone(),
        creation_id: roster.creation_id.clone(),
    };
    let mut bytes = 0;
    for file in &cut.manifest().files {
        let (key, sealed) = scope.prepare_file(&id, &roster.generation, cut.cut(), file)?;
        bytes += file.bytes;
        put(out, &key, &sealed)?;
    }
    let snapshot = scope.prepare(&owned, &cut, &roster, None, |_, _, _| false)?;
    put(
        out,
        &snapshot.manifest_object.0,
        &snapshot.manifest_object.1,
    )?;
    put(out, &snapshot.latest_object.0, &snapshot.latest_object.1)?;
    let streams = ObjectKey::streams(&scope.locator, &id)?;
    let sealed = scope.write_metadata(&streams, &*db_key(seed, &id)?, &roster)?;
    put(out, &streams, &sealed)?;
    let (key, sealed) = scope.prepare_inventory(&OwnerInventory {
        revision: 1,
        databases: vec![owned],
    })?;
    put(out, &key, &sealed)?;
    Ok(json!({"through": head.map_or(0, |head| head.seq),
        "files": cut.manifest().files.len(), "bytes": bytes}))
}

/// Read what the relay holds after the exported snapshot and write it as log files of
/// `per_file` entries, the same cut that the sender of the relay run made.
///
/// # Errors
/// Refuses an entry that does not follow the snapshot.
pub async fn export_tail(
    home: &Path,
    out: &Path,
    relay: &str,
    per_file: usize,
) -> Result<Value, String> {
    let seed = seed_of(home)?;
    let host = Host::boot_for_restore(home).await?;
    let result = write_tail(&host, &seed, out, relay, per_file).await;
    host.shutdown_databases().await?;
    result
}

async fn write_tail(
    host: &Host,
    seed: &[u8; 32],
    out: &Path,
    relay: &str,
    per_file: usize,
) -> Result<Value, String> {
    let ctx = context(host).await?;
    let roster: StreamRegistry = load(&out.join("roster.json"))?;
    let mut progress = OwnerProgress::load(&out.join("progress.json"))?;
    let row = roster.streams.first().ok_or("no stream")?;
    let mut cursor = cursor_of(&ctx, &progress, row)?;
    let client = RelayClient::for_host(host, relay)?;
    let listed = client.streams(&ctx.database_id, &ctx.owner_hex).await?;
    let head = listed
        .iter()
        .find(|stream| stream.is(&ctx.owner_hex, &row.stream))
        .map_or(0, |stream| stream.head_seq);
    let mut reader = StreamReader::new(
        &ctx.owner_hex,
        &row.stream,
        cursor.next_mutation_seq,
        Some(head),
    );
    let key = owned::content_encryption_key(seed, &ctx.database_id)?;
    let owner = cloud_log_storage::owner_locator(seed);
    let (mut files, mut entries, mut bytes) = (0u64, 0usize, 0usize);
    let mut chunk = Vec::new();
    loop {
        if reader.needs_page() {
            reader
                .fill(&ctx.database_id, &client)
                .await
                .map_err(|_| "cannot read the relay log")?;
        }
        let next = reader.pop();
        let ended = next.is_none() && reader.next_seq().is_none();
        chunk.extend(next);
        if chunk.len() == per_file || (ended && !chunk.is_empty()) {
            let frames: Vec<_> = chunk.iter().collect();
            let plain = relay_protocol::encode_segment(&frames)?.bytes;
            let object = ObjectKey::bundle(
                &owner,
                &ctx.database_id,
                &roster.generation,
                &row.stream,
                cursor.next_bundle_index,
            )?;
            let sealed = seal_object(&object, &key, &plain, rand::random())
                .map_err(|error| error.to_string())?;
            put(out, &object, &sealed)?;
            cursor = cloud_log_storage::decode_bundle(&plain, cursor)?.next();
            save_progress(&mut progress, None, cursor)?;
            files += 1;
            entries += chunk.len();
            bytes += sealed.len();
            chunk.clear();
        }
        if ended {
            break;
        }
    }
    progress.persist(&out.join("progress-end.json"))?;
    Ok(json!({"files": files, "entries": entries, "bytes": bytes, "through": head}))
}

/// Initial fetch through the relay: the shipping restore of a recovery phrase.
///
/// # Errors
/// Reports a failed restore.
pub async fn restore_relay(home: &Path, relay: &str) -> Result<Value, String> {
    let seed = seed_of(home)?;
    let started = Instant::now();
    let reports = crate::log_sync::restore_databases(home, &seed, relay, &[]).await?;
    let total = millis(started);
    let report = reports.first().ok_or("nothing restored")?;
    Ok(json!({"ms": total, "entries": report.replayed,
        "snapshot_ms": report.snapshot.as_ref().map(|base| base.download_ms),
        "snapshot_files": report.snapshot.as_ref().map(|base| base.files),
        "snapshot_bytes": report.snapshot.as_ref().map(|base| base.bytes)}))
}

/// Initial fetch through Direct Sync: the steps of `restore_owner` for a static inventory.
///
/// # Errors
/// Reports a failed restore.
pub async fn restore_direct(home: &Path, origin: &str) -> Result<Value, String> {
    let seed = seed_of(home)?;
    let started = Instant::now();
    let scope = SnapshotScope::from_seed(&seed);
    let reader = DirectRead::new(origin)?;
    let inventory = scope.discover(&reader).await?.ok_or("no inventory")?;
    let ids: Vec<String> = inventory
        .databases
        .iter()
        .map(|row| row.database_id.clone())
        .collect();
    owned::register_for_restore(home, &seed, &ids, &std::collections::BTreeMap::new())?;
    let staged = stage_owned_snapshots(home, &reader, &scope, &inventory.databases).await?;
    let host = Host::boot_for_restore(home).await?;
    let result = replay_owned(&host, &scope, &reader, &staged).await;
    let closed = host.shutdown_databases().await;
    drop(host);
    let replayed = result?;
    closed?;
    let total = millis(started);
    let (base, counts) = replayed.first().ok_or("nothing restored")?;
    persist_progress(home, &seed, base)?;
    let snapshot = &staged.first().ok_or("no snapshot")?.2;
    Ok(
        json!({"ms": total, "entries": counts.entries, "files": counts.files,
        "snapshot_ms": snapshot.download_ms, "snapshot_files": snapshot.files,
        "snapshot_bytes": snapshot.bytes}),
    )
}

/// A device that was away reads what it missed: one receive pass of the relay path.
///
/// # Errors
/// Reports a failed read.
pub async fn pull_relay(home: &Path, relay: &str) -> Result<Value, String> {
    let host = Host::boot_for_restore(home).await?;
    let result = async {
        let ctx = context(&host).await?;
        let client = RelayClient::for_host(&host, relay)?;
        let started = Instant::now();
        let (_, applied) = incoming::receive(&ctx, &client, false).await?;
        Ok::<_, String>(json!({"ms": millis(started), "entries": applied?.entries}))
    }
    .await;
    host.shutdown_databases().await?;
    result
}

/// The same with Direct Sync: owner turns, one after another, until no file is left.
///
/// # Errors
/// Reports a failed read.
pub async fn pull_direct(home: &Path, origin: &str, relay: &str) -> Result<Value, String> {
    let seed = seed_of(home)?;
    let host = Host::boot_for_restore(home).await?;
    let result = async {
        let id = host.owned.default_id();
        let scope = SnapshotScope::from_seed(&seed);
        let read = DirectRead::new(origin)?;
        let inventory = scope.discover(&read).await?.ok_or("no inventory")?;
        let database = inventory.databases.first().ok_or("no database")?;
        let selected = scope
            .select(&read, database, None)
            .await?
            .ok_or("no snapshot")?;
        let write = DirectWriter::new(NO_WRITES, SigningKey::from_bytes(&seed))?;
        let key = owned::content_encryption_key(&seed, id)?;
        let cursor_file = home.join("direct-r2-progress.json");
        let mut progress = OwnerProgress::load(&cursor_file)?;
        let turn = OwnerTurn {
            database_id: id,
            read: &read,
            write: &write,
            attachment_relay: relay,
            journal: &home.join("direct-r2-bundle.json"),
            cursor_file: &cursor_file,
            owner: &scope.locator,
            read_key: &key,
            shared: false,
        };
        let from: u64 = progress.streams.values().map(|c| c.next_mutation_seq).sum();
        let (started, mut files) = (Instant::now(), 0);
        loop {
            let advanced = turn.run(&host, &selected.roster, &mut progress).await?;
            files += advanced;
            if advanced == 0 {
                break;
            }
        }
        let to: u64 = progress.streams.values().map(|c| c.next_mutation_seq).sum();
        Ok::<_, String>(json!({"ms": millis(started), "entries": to - from, "files": files}))
    }
    .await;
    host.shutdown_databases().await?;
    result
}

/// Transport alone: fetch and open every log file, `at_once` at a time, and apply nothing.
///
/// # Errors
/// Reports a missing or invalid file.
pub async fn download(
    home: &Path,
    out: &Path,
    origin: &str,
    at_once: usize,
) -> Result<Value, String> {
    let seed = seed_of(home)?;
    let id = crate::personal_identity::database_id(&seed);
    let key = owned::content_encryption_key(&seed, &id)?;
    let owner = cloud_log_storage::owner_locator(&seed);
    let roster: StreamRegistry = load(&out.join("roster.json"))?;
    let stream = &roster.streams.first().ok_or("no stream")?.stream;
    let index = |name: &str| -> Result<u64, String> {
        let progress = OwnerProgress::load(&out.join(name))?;
        let held = progress.streams.get(stream);
        Ok(held.map_or(FIRST_BUNDLE_INDEX.get(), |c| c.next_bundle_index.get()))
    };
    let (first, end) = (index("progress.json")?, index("progress-end.json")?);
    let read = DirectRead::new(origin)?;
    let started = Instant::now();
    let results: Vec<Result<usize, String>> = futures::stream::iter(first..end)
        .map(|at| {
            let (read, key, owner, id, roster) = (&read, &key, &owner, &id, &roster);
            async move {
                let at = BundleIndex::new(at).ok_or("bad index")?;
                let object = ObjectKey::bundle(owner, id, &roster.generation, stream, at)?;
                let max = relay_protocol::MAX_SEGMENT_BYTES as usize + 64;
                let Fetch::Found(raw) = read.get(&object, max).await? else {
                    return Err("missing log file".to_owned());
                };
                open_object(&object, key, &raw.bytes).map_err(|error| error.to_string())?;
                Ok(raw.bytes.len())
            }
        })
        .buffered(at_once)
        .collect()
        .await;
    let bytes = results.into_iter().sum::<Result<usize, String>>()?;
    Ok(json!({"ms": millis(started), "files": end - first, "bytes": bytes}))
}

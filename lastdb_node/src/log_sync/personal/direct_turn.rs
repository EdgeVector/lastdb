//! A bounded native owner turn for the isolated direct-R2 DEV driver.
//! It is not called by the shipping relay daemon or selected by a network response.

use std::collections::BTreeMap;
use std::path::Path;

use cloud_log_storage::{
    BundleCursor, BundleKind, SnapshotCursor, StreamRegistry, FIRST_BUNDLE_INDEX,
};
use mutation_log::{EntryId, NodeKey, StreamId};
use serde::{Deserialize, Serialize};

use super::{database, engine, incoming, outgoing, Ctx, SyncDatabase};
use crate::host::databases::KeySource;
use crate::host::Host;
use crate::log_sync::direct_r2::metrics::{record, Event};
use crate::log_sync::direct_r2::{DirectRead, DirectWriter};
use crate::log_sync::relay::RelayClient;

/// Durable file cursors after a baseline. Signed mutation progress remains in the native store.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OwnerProgress {
    pub creation_id: String,
    pub generation: String,
    pub streams: BTreeMap<String, SnapshotCursor>,
}

impl OwnerProgress {
    /// Initialize the physical-file cursors from an authenticated, adopted native snapshot.
    ///
    /// # Errors
    /// Refuses malformed manifests and duplicate cursor streams.
    pub fn from_manifest(
        manifest: &cloud_log_storage::DirectSnapshotManifest,
    ) -> Result<Self, String> {
        manifest.validate()?;
        Ok(Self {
            creation_id: manifest.creation_id.clone(),
            generation: manifest.generation.clone(),
            streams: manifest
                .cursors
                .iter()
                .map(|cursor| (cursor.stream.clone(), cursor.clone()))
                .collect(),
        })
    }

    /// Load completed-file progress from the durable local cursor journal.
    ///
    /// # Errors
    /// Refuses a missing, malformed or oversized journal.
    pub fn load(path: &Path) -> Result<Self, String> {
        use std::io::Read as _;
        let file = std::fs::File::open(path).map_err(|_| "cannot open direct R2 cursor journal")?;
        let mut bytes = Vec::new();
        file.take(relay_protocol::MANIFEST_LIMIT + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "cannot read direct R2 cursor journal")?;
        if bytes.len() as u64 > relay_protocol::MANIFEST_LIMIT {
            return Err("direct R2 cursor journal exceeds its byte limit".into());
        }
        serde_json::from_slice(&bytes).map_err(|_| "invalid direct R2 cursor journal".into())
    }

    /// Persist an adopted fresh-home baseline before starting the first direct turn.
    ///
    /// # Errors
    /// Reports encode or filesystem failures; no turn should start after a failed save.
    pub fn persist(&self, path: &Path) -> Result<(), String> {
        let bytes = serde_json::to_vec(self).map_err(|_| "cannot encode direct R2 cursor")?;
        write_progress(path, &bytes)
    }
}

/// Paths and provider interfaces approved for one disposable owner database.
pub struct OwnerTurn<'a> {
    pub database_id: &'a str,
    pub read: &'a DirectRead,
    pub write: &'a DirectWriter,
    /// Enrolled DEV relay for B2 attachment put/get (not [`crate::host::Host::relay_base_url`]).
    pub attachment_relay: &'a str,
    pub journal: &'a Path,
    pub cursor_file: &'a Path,
    /// Owner locator under which objects live (foreign for accepted shares).
    pub owner: &'a str,
    /// Content key that opens sealed objects for this database.
    pub read_key: &'a [u8; 32],
    /// Accepted share: allow Link-keyed shared stores and member uploads.
    pub shared: bool,
}

/// Only a genuine miss or an empty local spool is idle. A verified file can
/// be present but blocked by a dependency or a paused native replay head.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::log_sync) enum StreamOutcome {
    Idle,
    Advanced,
    Blocked,
}

impl OwnerTurn<'_> {
    /// Run one bounded turn from authenticated metadata supplied by the DEV driver.
    /// Keep the ordinary relay dispatcher off for this database while running this driver.
    ///
    /// # Errors
    /// Refuses inconsistent local state, mixed transports, shared entries, or unverified data.
    pub async fn run(
        &self,
        host: &Host,
        roster: &StreamRegistry,
        progress: &mut OwnerProgress,
    ) -> Result<usize, String> {
        let results = self.run_due(host, roster, progress, |_| true).await?;
        let mut advanced = 0;
        for (_, state) in results {
            match state {
                StreamOutcome::Advanced => advanced += 1,
                StreamOutcome::Blocked => {
                    return Err("direct R2 replay blocked with the file cursor preserved".into());
                }
                StreamOutcome::Idle => {}
            }
        }
        Ok(advanced)
    }

    /// Check one file per due peer. Local publication is always eligible when
    /// the coordinator runs, even if every remote reader is backing off.
    pub(in crate::log_sync) async fn run_due(
        &self,
        host: &Host,
        roster: &StreamRegistry,
        progress: &mut OwnerProgress,
        due: impl Fn(&str) -> bool,
    ) -> Result<Vec<(String, StreamOutcome)>, String> {
        let lock = engine::turn_lock(&host.home, self.database_id);
        let _guard = lock.lock().await;
        let database = host
            .databases
            .find(self.database_id)
            .ok_or("direct R2 owner database is not open")?
            .map_err(|_| "direct R2 owner database is not serving")?;
        if !host.databases.is_serving(&database)
            || (self.shared && !matches!(&database.keys, KeySource::Link { .. }))
            || (!self.shared
                && (database.is_shared() || !matches!(&database.keys, KeySource::SeedAndId)))
        {
            return Err("direct R2 DEV turn requires an enrolled database".into());
        }
        let creation = database::held_creation(host, &database)
            .await?
            .ok_or("direct R2 driver must install a verified baseline first")?;
        let ctx = Ctx {
            host,
            target: std::sync::Arc::new(SyncDatabase::of(host, &database, creation)?),
        };
        roster.validate()?;
        if roster.creation_id != ctx.creation_entry_id.to_hex()
            || roster.creation_id != progress.creation_id
            || roster.generation != progress.generation
        {
            return Err("direct R2 baseline and verified writer registry disagree".into());
        }
        if progress
            .streams
            .keys()
            .any(|id| !roster.streams.iter().any(|row| row.stream == *id))
        {
            return Err("direct R2 registry lost a writer with a durable cursor".into());
        }
        let mut results = Vec::new();
        let mut applied = false;
        for stream in &roster.streams {
            if stream.stream != ctx.device_hex && !due(&stream.stream) {
                continue;
            }
            let state = self
                .one_stream(host, &ctx, roster, progress, stream)
                .await?;
            applied |= state == StreamOutcome::Advanced && stream.stream != ctx.device_hex;
            results.push((stream.stream.clone(), state));
        }
        if !self.shared && applied {
            let _ = crate::log_sync::incorporate::moderate(&ctx, &[]).await?;
        }
        Ok(results)
    }

    async fn one_stream(
        &self,
        host: &Host,
        ctx: &Ctx<'_>,
        roster: &StreamRegistry,
        progress: &mut OwnerProgress,
        stream: &cloud_log_storage::RegisteredStream,
    ) -> Result<StreamOutcome, String> {
        let cursor = cursor_of(ctx, progress, stream)?;
        if stream.stream == ctx.device_hex {
            let uploader = outgoing::direct::DirectUpload {
                writer: self.write,
                journal: self.journal,
                owner: self.owner,
                generation: &roster.generation,
                read_key: self.read_key,
                attachment_relay: self.attachment_relay,
                proposals: stream.stream_kind == BundleKind::Proposal,
            };
            return match uploader.publish_next(ctx, cursor).await? {
                Some(prepared) => {
                    record(Event::Published);
                    let next = prepared.decoded.next();
                    save_progress(progress, self.cursor_file, next)?;
                    prepared.retire_after_commit(self.journal, next)?;
                    Ok(StreamOutcome::Advanced)
                }
                None => Ok(StreamOutcome::Idle),
            };
        }
        let file = if stream.stream_kind == BundleKind::Proposal {
            self.read
                .poll_proposal(self.owner, &roster.generation, self.read_key, cursor)
                .await?
        } else {
            self.read
                .poll_bundle(self.owner, &roster.generation, self.read_key, cursor)
                .await?
        };
        let Some(file) = file else {
            return Ok(StreamOutcome::Idle);
        };
        let client = RelayClient::for_host(host, self.attachment_relay)?;
        if let Some(next) = incoming::direct::apply_direct_bundle(ctx, &client, &file).await? {
            save_progress(progress, self.cursor_file, next)?;
            record(Event::Applied);
            Ok(StreamOutcome::Advanced)
        } else {
            Ok(StreamOutcome::Blocked)
        }
    }
}

fn cursor_of(
    ctx: &Ctx<'_>,
    progress: &OwnerProgress,
    stream: &cloud_log_storage::RegisteredStream,
) -> Result<BundleCursor, String> {
    let signer = NodeKey::from_hex(&stream.signer).map_err(|_| "bad direct R2 signer")?;
    let stream_id = StreamId::from_hex(&stream.stream).map_err(|_| "bad direct R2 stream")?;
    let (file, mutation, previous) = match progress.streams.get(&stream.stream) {
        Some(held) if held.stream == stream.stream => (
            held.next_bundle_index,
            held.next_mutation_seq,
            match &held.last_entry_id {
                Some(id) => EntryId::from_hex(id).map_err(|_| "bad direct R2 saved predecessor")?,
                None => EntryId::from_bytes([0; 32]),
            },
        ),
        Some(_) => return Err("direct R2 saved cursor names the wrong stream".into()),
        None => (
            FIRST_BUNDLE_INDEX,
            stream.first_mutation_seq,
            EntryId::from_bytes([0; 32]),
        ),
    };
    Ok(BundleCursor {
        database: ctx.database,
        signer,
        stream: stream_id,
        next_bundle_index: file,
        next_mutation_seq: mutation,
        previous,
    })
}

fn save_progress(
    progress: &mut OwnerProgress,
    path: &Path,
    next: BundleCursor,
) -> Result<(), String> {
    let mut updated = progress.clone();
    let stream = next.stream.to_hex();
    updated.streams.insert(
        stream.clone(),
        SnapshotCursor {
            stream,
            next_bundle_index: next.next_bundle_index,
            next_mutation_seq: next.next_mutation_seq,
            last_entry_id: Some(next.previous.to_hex()),
        },
    );
    updated.persist(path)?;
    *progress = updated;
    Ok(())
}

pub(in crate::log_sync) fn write_progress(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or("direct R2 progress must be in a local directory")?;
    let temporary = path.with_extension(format!("staging-{}", uuid::Uuid::new_v4()));
    let result = (|| -> std::io::Result<()> {
        use std::io::Write as _;
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)?;
        std::fs::File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
        return Err("cannot durably save direct R2 file cursor; keep the journal".into());
    }
    Ok(())
}

/// Stage the first physical file from the native accepted spool of a disposable fixture.
/// This uses the same bundler as the writer, but neither requests a lease nor retires the spool.
/// Attachment bytes are uploaded later when the staged file is published.
///
/// # Errors
/// Refuses mismatched scope, a non-genesis device cursor, or an empty spool.
pub async fn stage_dev_first_bundle(
    host: &Host,
    database_id: &str,
    roster: &StreamRegistry,
    paths: &super::super::direct_r2::DevPaths,
) -> Result<super::super::direct_r2::PreparedBundle, String> {
    let lock = engine::turn_lock(&host.home, database_id);
    let _guard = lock.lock().await;
    let progress = OwnerProgress::load(&paths.cursor_file)?;
    let database = host
        .databases
        .find(database_id)
        .ok_or("direct R2 fixture database is not open")?
        .map_err(|_| "direct R2 fixture database is not available")?;
    if !host.databases.is_serving(&database)
        || database.is_shared()
        || !matches!(&database.keys, KeySource::SeedAndId)
    {
        return Err("direct R2 first bundle requires an isolated owner database".into());
    }
    let creation = crate::database_creation::persisted(&database.store)
        .await?
        .ok_or("direct R2 fixture needs a saved native creation")?;
    let ctx = Ctx {
        host,
        target: std::sync::Arc::new(SyncDatabase::of(host, &database, creation)?),
    };
    roster.validate()?;
    if roster.creation_id != ctx.creation_entry_id.to_hex()
        || roster.creation_id != progress.creation_id
        || roster.generation != progress.generation
    {
        return Err("direct R2 fixture differs from its verified baseline".into());
    }
    let stream = roster
        .streams
        .iter()
        .find(|stream| stream.stream == ctx.device_hex)
        .ok_or("direct R2 fixture did not register the native writer stream")?;
    let cursor = cursor_of(&ctx, &progress, stream)?;
    if cursor.next_bundle_index != FIRST_BUNDLE_INDEX
        || cursor.next_mutation_seq != stream.first_mutation_seq
        || cursor.previous != EntryId::from_bytes([0; 32])
        || ctx.own_head().await?.is_some()
    {
        return Err("direct R2 fixture is beyond the first publish boundary".into());
    }
    let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
    let owner = cloud_log_storage::owner_locator(&seed);
    let key = crate::host::owned::content_encryption_key(&seed, database_id)?;
    outgoing::direct::stage_next(
        &ctx,
        cursor,
        0,
        &outgoing::direct::StageTarget {
            journal: &paths.bundle_journal,
            owner: &owner,
            generation: &roster.generation,
            read_key: &key,
            proposals: false,
        },
    )
    .await?
    .ok_or_else(|| "direct R2 fixture has no real accepted edits to stage".into())
}

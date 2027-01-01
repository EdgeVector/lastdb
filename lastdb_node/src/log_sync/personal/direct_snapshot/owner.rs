//! The first snapshot of an owned database, which may hold data already, of any size.
//!
//! The device registers its writer, sends the files and the manifest as every newer snapshot
//! does, then announces the snapshot. Writes that wait in the spool are numbered first, so the
//! snapshot holds them. A restart before the announcement cuts and sends again. The
//! announcement is kept on disk first, so a restart after it sends the same one and never
//! another cut.
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cloud_log_storage::{
    directory::AnnouncementKind, LatestSnapshot, OwnedDatabase, RegisteredStream, StreamRegistry,
};
use relay_protocol::MANIFEST_LIMIT;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use super::renew::{upload::Job, ONE};
use super::{db_key, hex_lower, SelectedSnapshot, SnapshotScope};
use crate::host::cloud_sync::disk_convert::snapshot_to_disk;
use crate::host::cloud_sync::{empty_snapshot, SnapshotState, SnapshotStatus};
use crate::host::Host;
use crate::log_sync::chain_grant::now_ms;
use crate::log_sync::direct_r2::{
    lookup, persist_new, DevPaths, DirectRead, DirectWriter, Fetch, OwnerProgress, Registration,
};
use crate::log_sync::personal::direct_capture::{capture, CapturedOwnerSnapshot};
use crate::log_sync::personal::{
    attachment_repair, database, engine, note_billing_error, outgoing, snapshot_known,
    snapshot_state, Ctx, SyncDatabase,
};
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

/// How often a cut is tried while local writes keep arriving.
const TRIES: u32 = 50;
const UPLOADING: &str =
    "Direct Sync is uploading the first snapshot; this database is not backed up there yet";
const FAILED: &str = "the first Direct Sync snapshot did not finish; it is tried again";
const TAKEN: &str = "another device already published this database to direct R2";

/// What the first publication of one database needs.
pub(in crate::log_sync) struct First<'a> {
    pub host: &'a Host,
    pub id: &'a str,
    pub read: &'a DirectRead,
    pub write: &'a DirectWriter,
    pub relay: &'a str,
    pub paths: &'a DevPaths,
    /// The kept announcement.
    pub journal: &'a Path,
    /// The kept writer registration.
    pub registration: &'a Path,
    /// Holds the creation and the generation of this publication.
    pub progress: &'a OwnerProgress,
    pub writer: &'a RegisteredStream,
}

#[derive(Serialize, Deserialize)]
struct Announced {
    kind: AnnouncementKind,
    fact: Vec<u8>,
}

/// Keep the announcement before it goes out.
pub(super) fn keep(journal: &Path, kind: &AnnouncementKind, fact: &[u8]) -> Result<(), String> {
    let kept = Announced {
        kind: kind.clone(),
        fact: fact.to_vec(),
    };
    let id = hex_lower(&rand::random::<[u8; 32]>());
    if !persist_new(journal, &id, &kept)? {
        return Err("direct R2 announcement journal appeared concurrently".into());
    }
    Ok(())
}

fn kept(journal: &Path) -> Result<Option<Announced>, String> {
    let error = "invalid direct R2 announcement journal";
    crate::offline_home::read_private_named(journal, 256 * 1024, error, error)?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(|_| error.to_owned()))
        .transpose()
}

/// The generation of the first snapshot, from its kept announcement. A later move to another
/// prefix does not change it.
pub(in crate::log_sync) fn first_generation(journal: &Path) -> Result<Option<String>, String> {
    Ok(match kept(journal)?.map(|kept| kept.kind) {
        Some(AnnouncementKind::Snapshot { generation, .. }) => Some(generation),
        _ => None,
    })
}

/// The fact that names `snapshot` as the newest one.
pub(super) fn announcement(snapshot: &LatestSnapshot) -> AnnouncementKind {
    AnnouncementKind::Snapshot {
        generation: snapshot.generation.clone(),
        manifest_id: snapshot.manifest_id.clone(),
        manifest_sha256: snapshot.manifest_sha256.clone(),
        manifest_bytes: snapshot.manifest_bytes,
        revision: snapshot.revision,
    }
}

/// Persist and expose the selected snapshot metadata when `snapshot-known.json` is absent,
/// names a different manifest, or lacks complete status facts. `state` tells how this node came
/// to a snapshot that it has not recorded yet.
pub(in crate::log_sync) fn record_selected(
    host: &Host,
    id: &str,
    relay: &str,
    writer_stream: Option<&str>,
    selected: &SelectedSnapshot,
    state: SnapshotState,
) {
    let Ok(existing) = snapshot_known::known_checked(&host.home, id) else {
        tracing::warn!(
            target: "lastdbd::log_sync",
            "preserving unreadable snapshot status; a newer LastDB may be required"
        );
        return;
    };
    let same_manifest = existing.as_ref().filter(|saved| {
        saved.manifest_blob_id.as_deref() == Some(selected.latest.manifest_sha256.as_str())
    });
    if let Some(saved) = same_manifest.filter(|saved| {
        matches!(
            saved.state,
            SnapshotState::Published | SnapshotState::Installed
        ) && saved.taken_at_ms.is_some()
            && saved.files.is_some()
            && saved.bytes.is_some()
            && saved.relay.is_some()
            && saved.last_seq.is_some()
    }) {
        host.cloud_sync.record_snapshot(id, saved.clone());
        return;
    }
    let state = same_manifest
        .filter(|saved| {
            matches!(
                saved.state,
                SnapshotState::Published | SnapshotState::Installed
            )
        })
        .map_or(state, |saved| saved.state);
    let taken_at_ms = same_manifest
        .and_then(|saved| saved.taken_at_ms)
        .unwrap_or_else(now_ms);
    let bytes: u64 = selected.manifest.files.iter().map(|file| file.bytes).sum();
    let last_seq = writer_stream
        .and_then(|stream| {
            selected
                .manifest
                .cursors
                .iter()
                .find(|cursor| cursor.stream == stream)
        })
        .map_or(0, |cursor| cursor.next_mutation_seq.saturating_sub(1));
    let status = SnapshotStatus {
        state,
        taken_at_ms: Some(taken_at_ms),
        files: Some(selected.manifest.files.len() as u64),
        bytes: Some(bytes),
        relay: Some(snapshot_known::origin(relay)),
        manifest_blob_id: Some(selected.latest.manifest_sha256.clone()),
        last_seq: Some(last_seq),
        seq: Some(selected.latest.revision),
        streams: Some(selected.manifest.cursors.len() as u64),
        message: None,
    };
    let path = snapshot_state::file_of(
        &host.home,
        id,
        disk_format::layout::LOG_SYNC_SNAPSHOT_KNOWN_FILE,
    );
    let file = snapshot_to_disk(&status);
    let written = serde_json::to_vec(&file)
        .map_err(|error| error.to_string())
        .and_then(|bytes| disk::write_private(&path, &bytes).map_err(|error| error.to_string()));
    if let Err(error) = written {
        tracing::warn!(
            target: "lastdbd::log_sync",
            %error,
            "the snapshot record for status could not be saved"
        );
    }
    snapshot_known::clear_refusal(&host.home, id);
    host.cloud_sync.record_snapshot(id, status);
}

impl First<'_> {
    /// Publish unless it already is. Returns the file cursors that follow the published
    /// snapshot.
    pub(in crate::log_sync) async fn publish(&self) -> Result<OwnerProgress, String> {
        let selected = if let Some(selected) = self.published().await? {
            selected
        } else {
            self.show(SnapshotState::InProgress, UPLOADING);
            self.announce().await.inspect_err(|_| {
                self.show(SnapshotState::Blocked, FAILED);
            })?
        };
        if let Some(prefix) = self.progress.prefix.as_deref() {
            if let Err(error) = self.write.activate_prefix(self.id, 0, prefix).await {
                let loc = self
                    .write
                    .fetch_location(self.id)
                    .await
                    .map_err(|_| String::from(error))?;
                if loc.prefix.as_deref() != Some(prefix) || loc.prefix_epoch == 0 {
                    return Err("the first direct R2 snapshot prefix could not be activated".into());
                }
            }
        }
        record_selected(
            self.host,
            self.id,
            self.relay,
            Some(self.writer.stream.as_str()),
            &selected,
            SnapshotState::Published,
        );
        let mut progress = OwnerProgress::from_manifest(&selected.manifest)?;
        progress.prefix.clone_from(&self.progress.prefix);
        progress.prefix_epoch = self.progress.prefix_epoch;
        Ok(progress)
    }

    /// Send the snapshot, or the kept announcement of it, until the storage shows it.
    async fn announce(&self) -> Result<SelectedSnapshot, String> {
        let write = self.write.with_prefix(self.progress.prefix.clone());
        match kept(self.journal)? {
            Some(sent) => {
                write.publish_fact(self.id, sent.kind, &sent.fact).await?;
            }
            None => self.send(&write).await?,
        }
        self.published()
            .await?
            .ok_or_else(|| "the first direct R2 snapshot is not yet visible".into())
    }

    /// Say in the status that Direct Sync holds no snapshot of this database. The record of a
    /// snapshot on the earlier relay stays on disk and is not shown as this one.
    fn show(&self, state: SnapshotState, message: &str) {
        let status = &self.host.cloud_sync;
        let snapshot = SnapshotStatus {
            state,
            message: Some(message.to_owned()),
            ..empty_snapshot()
        };
        status.record_snapshot(self.id, snapshot);
        status.record_turn(self.id, Some(message.to_owned()), true);
    }

    /// The snapshot that the storage holds, if it is this publication.
    async fn published(&self) -> Result<Option<SelectedSnapshot>, String> {
        let seed = Zeroizing::new(self.host.keypair.secret_key_bytes());
        let owned = OwnedDatabase {
            database_id: self.id.to_owned(),
            creation_id: self.progress.creation_id.clone(),
        };
        let selected = SnapshotScope::from_seed(&seed)
            .with_prefix(self.progress.prefix.clone())
            .select(self.read, &owned, None)
            .await?;
        if selected
            .as_ref()
            .is_some_and(|s| s.latest.generation != self.progress.generation)
        {
            return Err(TAKEN.into());
        }
        Ok(selected)
    }

    /// Register this writer, unless another publication of the database got there.
    async fn register(&self, write: &DirectWriter) -> Result<(), String> {
        let seed = Zeroizing::new(self.host.keypair.secret_key_bytes());
        let scope = SnapshotScope::from_seed(&seed).with_prefix(self.progress.prefix.clone());
        let key = db_key(&seed, self.id)?;
        let path = crate::log_sync::direct_r2::paths::streams_key(
            &scope.locator,
            self.id,
            self.progress.prefix.as_deref(),
        )?;
        let listed = match self.read.get(&path, MANIFEST_LIMIT as usize).await? {
            Fetch::Found(raw) => {
                let owner = scope.signer.verifying_key();
                lookup::roster(&raw.bytes, &path, &key, &owner)?
            }
            _ => StreamRegistry {
                streams: Vec::new(),
                ..self.roster()
            },
        };
        if listed.generation != self.progress.generation {
            return Err(TAKEN.into());
        }
        let registration = Registration {
            database: self.id,
            write,
            signer: &scope.signer,
            key: &key,
            progress: self.progress,
        };
        registration
            .publish(self.registration, self.writer, &listed)
            .await
    }

    fn roster(&self) -> StreamRegistry {
        StreamRegistry {
            creation_id: self.progress.creation_id.clone(),
            generation: self.progress.generation.clone(),
            revision: 1,
            streams: vec![self.writer.clone()],
        }
    }

    /// Cut the database and send it. One snapshot of the process goes up at a time.
    async fn send(&self, write: &DirectWriter) -> Result<(), String> {
        let _one = ONE
            .try_acquire()
            .map_err(|_| "another direct R2 snapshot is going up")?;
        self.register(write).await?;
        let roster = self.roster();
        for _ in 0..TRIES {
            let (taken_at_ms, started) = (now_ms(), Instant::now());
            let Some(cut) = self.cut(&roster).await? else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            let ctx = Ctx {
                host: self.host,
                target: Arc::clone(&cut.target),
                log: None,
            };
            let job = Job {
                ctx: &ctx,
                read: self.read,
                write,
                relay: self.relay,
                prior: None,
                last: None,
                first: Some(self.journal),
                roster: &roster,
                taken_at_ms,
                started,
            };
            let Err(error) = job.run(cut).await else {
                return Ok(());
            };
            // A repaired file goes up as a write first: the next cut holds it.
            if error != attachment_repair::RECUT {
                note_billing_error(self.host, self.id, true, &error);
                return Err(error);
            }
        }
        Err("local writes have not settled for the first direct R2 snapshot".into())
    }

    /// Number the waiting writes, then pause the files.
    async fn cut(&self, roster: &StreamRegistry) -> Result<Option<CapturedOwnerSnapshot>, String> {
        {
            let lock = engine::turn_lock(&self.host.home, self.id);
            let _turn = lock.lock().await;
            let database = self
                .host
                .databases
                .find(self.id)
                .ok_or("direct R2 snapshot database is not open")?
                .map_err(|_| "direct R2 snapshot database is not serving")?;
            let entry = database::held_creation(self.host, &database)
                .await?
                .ok_or("direct R2 snapshot requires a verified creation")?;
            let ctx = Ctx {
                host: self.host,
                target: Arc::new(SyncDatabase::of(self.host, &database, entry)?),
                log: None,
            };
            outgoing::direct::number_waiting(&ctx, self.relay).await?;
        }
        capture(
            self.host,
            self.id,
            roster,
            (&self.paths.cursor_file, &self.paths.bundle_journal),
            1,
            RelayClient::named_files_at(self.relay),
        )
        .await
    }
}

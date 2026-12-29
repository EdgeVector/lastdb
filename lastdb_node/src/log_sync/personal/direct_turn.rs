//! A bounded native owner turn for the isolated direct-R2 DEV driver.
//! It is not called by the shipping relay daemon or selected by a network response.

use std::collections::BTreeMap;
use std::path::Path;

use cloud_log_storage::{SnapshotCursor, StreamRegistry, FIRST_BUNDLE_INDEX};
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use serde::{Deserialize, Serialize};

use super::outgoing::direct::BundleWrite;
use super::{database, engine, outgoing, Ctx, SyncDatabase};
use crate::host::databases::KeySource;
use crate::host::Host;
use crate::log_sync::direct_r2::metrics::{record, Event};
use crate::log_sync::direct_r2::reader::{self, Source, StreamOutcome};
use crate::log_sync::direct_r2::{DirectRead, DirectWriter};

/// Durable file cursors after a baseline. Signed mutation progress remains in the native store.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OwnerProgress {
    pub creation_id: String,
    pub generation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(default)]
    pub prefix_epoch: u64,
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
            prefix: None,
            prefix_epoch: 0,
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

/// Where log file 1 of `stream` starts: after the entry `head`, or at the start of a writer
/// that has none. Entries up to there are in the snapshot alone.
pub(in crate::log_sync) fn position_after(
    stream: &cloud_log_storage::RegisteredStream,
    head: Option<&ReplayStreamHead>,
) -> Result<SnapshotCursor, String> {
    let head = head.filter(|head| head.seq != 0);
    let next = match head {
        Some(head) => head.seq.checked_add(1),
        None => Some(stream.first_mutation_seq),
    };
    Ok(SnapshotCursor {
        stream: stream.stream.clone(),
        next_bundle_index: FIRST_BUNDLE_INDEX,
        next_mutation_seq: next.ok_or("direct R2 writer sequence overflow")?,
        last_entry_id: head.map(|head| head.hash.clone()),
    })
}

/// Give a writer without a file cursor the one that follows what the store holds of it. It is
/// saved before the first file is applied, so the store's head is not read for it again.
pub(in crate::log_sync) async fn hold_position(
    ctx: &Ctx<'_>,
    progress: &mut OwnerProgress,
    stream: &cloud_log_storage::RegisteredStream,
    journal: Option<&Path>,
) -> Result<(), String> {
    if progress.streams.contains_key(&stream.stream) {
        return Ok(());
    }
    let name = format!("{}:{}", stream.signer, stream.stream);
    let head = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(std::slice::from_ref(&name))
        .await
        .map_err(|error| format!("a stream head could not be read: {error}"))?
        .pop()
        .flatten();
    let cursor = position_after(stream, head.as_ref())?;
    progress.streams.insert(stream.stream.clone(), cursor);
    if let Some(path) = journal {
        progress.persist(path)?;
    }
    Ok(())
}

/// Local bundle publication that did not settle. Staged work stays in the journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::log_sync) enum UnsettledWrite {
    Pending,
    CloneConflict,
}

/// One due owner turn: peer outcomes, the next moderation wait, and any unsettled local write.
pub(in crate::log_sync) struct DueTurn {
    pub results: Vec<(String, StreamOutcome)>,
    pub moderate_wait: Option<std::time::Duration>,
    pub unsettled: Option<UnsettledWrite>,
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
        let due = self.run_due(host, roster, progress, |_| true).await?;
        match due.unsettled {
            Some(UnsettledWrite::Pending) => {
                return Err(
                    "direct R2 upload not yet confirmed; retry the same staged file".into(),
                );
            }
            Some(UnsettledWrite::CloneConflict) => {
                return Err(
                    "another object occupies the direct R2 file; staged work preserved".into(),
                );
            }
            None => {}
        }
        let mut advanced = 0;
        for (_, state) in due.results {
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

    /// Read each due peer once. Local publication is always eligible when
    /// the coordinator runs, even if every remote reader is backing off.
    ///
    /// The optional duration is the soonest owner moderation retry (inbox/renewal).
    pub(in crate::log_sync) async fn run_due(
        &self,
        host: &Host,
        roster: &StreamRegistry,
        progress: &mut OwnerProgress,
        due: impl Fn(&str) -> bool,
    ) -> Result<DueTurn, crate::log_sync::direct_r2::AdmissionError> {
        let lock = engine::turn_lock(&host.home, self.database_id);
        let _guard = lock.lock().await;
        let database = host
            .databases
            .find(self.database_id)
            .ok_or("direct R2 owner database is not open")?
            .map_err(|_| "direct R2 owner database is not serving")?;
        if !host.databases.is_serving(&database)
            || (self.shared && !matches!(&database.keys, KeySource::Link { .. }))
            || (!self.shared && !matches!(&database.keys, KeySource::SeedAndId))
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
        let pass = self.read_peers(&ctx, roster, progress, due).await;
        let mut results = pass.reads;
        let own = roster
            .streams
            .iter()
            .find(|row| row.stream == ctx.device_hex);
        if let Some(stream) = own {
            match self.publish_own(&ctx, roster, progress, stream).await? {
                LocalStream::Outcome(state) => results.push((stream.stream.clone(), state)),
                LocalStream::Unsettled(unsettled) => {
                    return Ok(DueTurn {
                        results,
                        moderate_wait: None,
                        unsettled: Some(unsettled),
                    });
                }
            }
        }
        // Every other writer had its turn, and what this device wrote is on its way.
        if let Some(error) = pass.failed {
            return Err(error.into());
        }
        // Another owner device may have decided a proposal in entries this one still has to
        // read. Deciding it here again would write over its later edits.
        let behind = roster.streams.iter().any(|stream| {
            stream.signer == ctx.owner_hex
                && stream.stream != ctx.device_hex
                && results
                    .iter()
                    .any(|(id, state)| *id == stream.stream && *state != StreamOutcome::Idle)
        });
        let moderate_wait = if self.shared || behind {
            None
        } else {
            let outcome = crate::log_sync::incorporate::moderate(&ctx, &[]).await?;
            moderate_wait(&outcome)
        };
        Ok(DueTurn {
            results,
            moderate_wait,
            unsettled: None,
        })
    }

    /// Read the peers that are due. A failure of one does not keep the others back.
    async fn read_peers(
        &self,
        ctx: &Ctx<'_>,
        roster: &StreamRegistry,
        progress: &mut OwnerProgress,
        due: impl Fn(&str) -> bool,
    ) -> PeerReads {
        let prefix = progress.prefix.clone();
        let source = Source {
            read: self.read,
            locator: self.owner,
            prefix: prefix.as_deref(),
            key: self.read_key,
            attachment_relay: self.attachment_relay,
        };
        let journal = Some(self.cursor_file);
        let pass = reader::read_pass(ctx, &source, roster, progress, journal, due).await;
        PeerReads {
            reads: pass
                .reads
                .into_iter()
                .map(|(id, read)| (id, read.state))
                .collect(),
            failed: pass.failed,
        }
    }

    /// Send the next file of this device.
    async fn publish_own(
        &self,
        ctx: &Ctx<'_>,
        roster: &StreamRegistry,
        progress: &mut OwnerProgress,
        stream: &cloud_log_storage::RegisteredStream,
    ) -> Result<LocalStream, crate::log_sync::direct_r2::AdmissionError> {
        hold_position(ctx, progress, stream, Some(self.cursor_file)).await?;
        let cursor = reader::cursor_of(ctx, progress, stream)?;
        let uploader = outgoing::direct::DirectUpload {
            writer: self.write,
            journal: self.journal,
            owner: self.owner,
            generation: &roster.generation,
            read_key: self.read_key,
            attachment_relay: self.attachment_relay,
        };
        match uploader.publish_next(ctx, cursor).await? {
            BundleWrite::Confirmed(prepared) => {
                record(Event::Published);
                let next = prepared.decoded.next();
                reader::save_progress(progress, Some(self.cursor_file), next)?;
                prepared.retire_after_commit(self.journal, next)?;
                Ok(LocalStream::Outcome(StreamOutcome::Advanced))
            }
            BundleWrite::Idle => Ok(LocalStream::Outcome(StreamOutcome::Idle)),
            BundleWrite::Pending => Ok(LocalStream::Unsettled(UnsettledWrite::Pending)),
            BundleWrite::CloneConflict => Ok(LocalStream::Unsettled(UnsettledWrite::CloneConflict)),
        }
    }
}

struct PeerReads {
    reads: Vec<(String, StreamOutcome)>,
    failed: Option<String>,
}

enum LocalStream {
    Outcome(StreamOutcome),
    Unsettled(UnsettledWrite),
}

fn moderate_wait(
    outcome: &crate::log_sync::incorporate::ModerateOutcome,
) -> Option<std::time::Duration> {
    let now = crate::log_sync::chain_grant::now_ms();
    [outcome.inbox_due_at_ms, outcome.renewal_at_ms]
        .into_iter()
        .flatten()
        .filter(|&due| due > now)
        .map(|due| std::time::Duration::from_millis(due - now))
        .min()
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
            use os_compat::unix::fs::OpenOptionsExt;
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

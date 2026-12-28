//! Send one cut.

use app_identity_crypto::hex_lower;
use cloud_log_storage::{
    directory::{stream_tag, AnnouncementKind},
    RegisteredStream, WriteTarget, FIRST_BUNDLE_INDEX,
};
use futures::{stream, StreamExt, TryStreamExt};

use super::super::files::{fetch, fetch_index_at, is_stored, opens, target_of_at};
use super::super::{db_key, native_list, owner};
use super::*;
use crate::host::cloud_sync::SnapshotState;
use crate::log_sync::direct_r2::facts;
use crate::log_sync::direct_r2::reader::{snapshot, Source};
use crate::log_sync::direct_r2::WriteOutcome;
use crate::log_sync::personal::snapshot_upload::elapsed_ms;
use crate::log_sync::personal::{
    attachment_chunks, attachment_links, attachment_missing, attachment_publish,
};

/// Files that go up at once, and the most MiB they may hold in memory.
const FILES_AT_ONCE: usize = 8;
const ROOM: u32 = 64;

pub(in super::super) struct Job<'a> {
    pub ctx: &'a Ctx<'a>,
    pub read: &'a DirectRead,
    pub write: &'a DirectWriter,
    pub relay: &'a str,
    /// `None` for the first snapshot of the database.
    pub last: Option<&'a SelectedSnapshot>,
    /// Where the first snapshot keeps its fact before it announces it.
    pub first: Option<&'a std::path::Path>,
    pub roster: &'a StreamRegistry,
    pub taken_at_ms: u64,
    pub started: Instant,
}

impl Job<'_> {
    /// Its report, and the new snapshot. `None` when the last one holds the same.
    pub(in super::super) async fn run(
        &self,
        cut: CapturedOwnerSnapshot,
    ) -> Result<(Report, Option<clear::Named>), String> {
        let ctx = self.ctx;
        let capture_ms = elapsed_ms(self.started);
        let uploading = Instant::now();
        known::mark(ctx, SnapshotState::InProgress, None);
        let (cut, index) = self.attachments(cut).await?;
        let manifest = &cut.manifest;
        let mut report = Report {
            seq: self.last.map_or(0, |last| last.latest.revision),
            files: manifest.files.len(),
            snapshot_bytes: manifest.files.iter().map(|file| file.bytes).sum(),
            uploaded_files: 0,
            uploaded_bytes: 0,
            streams: manifest.cursors.len(),
            capture_ms,
            upload_ms: 0,
        };
        let last = self.last.map(|last| &last.manifest);
        let rotating = self.last.is_some();
        if !rotating
            && last.is_some_and(|l| l.files == manifest.files && l.cursors == manifest.cursors)
        {
            return Ok((report, None));
        }
        let seed = Zeroizing::new(ctx.host.keypair.secret_key_bytes());
        let (cut, roster, staged_scope, staged_write, expected_epoch, new_prefix) = if rotating {
            let location = self
                .write
                .fetch_location(&ctx.database_id)
                .await
                .map_err(String::from)?;
            let new_prefix = hex_lower(&rand::random::<[u8; 32]>());
            let owner_stream = RegisteredStream {
                signer: ctx.identity.signer.to_hex(),
                stream: ctx.identity.stream.to_hex(),
                first_mutation_seq: 1,
            };
            let new_roster = StreamRegistry {
                creation_id: cut.manifest.creation_id.clone(),
                generation: new_prefix.clone(),
                revision: 1,
                streams: vec![owner_stream],
            };
            let mut cut = cut;
            cut.manifest.generation.clone_from(&new_prefix);
            cut.manifest.revision = 1;
            cut.manifest.roster_revision = 1;
            cut.manifest
                .cursors
                .retain(|cursor| cursor.stream == ctx.device_hex);
            for cursor in &mut cut.manifest.cursors {
                cursor.next_bundle_index = FIRST_BUNDLE_INDEX;
            }
            let scope = SnapshotScope::from_seed(&seed).with_prefix(Some(new_prefix.clone()));
            let write = self.write.with_prefix(Some(new_prefix.clone()));
            (
                cut,
                new_roster,
                scope,
                write,
                Some(location.prefix_epoch),
                Some(new_prefix),
            )
        } else {
            let scope =
                SnapshotScope::from_seed(&seed).with_prefix(self.write.prefix().map(str::to_owned));
            (
                cut,
                self.roster.clone(),
                scope,
                self.write.clone(),
                None,
                None,
            )
        };
        let source = Source {
            read: self.read,
            locator: &staged_scope.locator,
            prefix: self.write.prefix(),
            key: ctx.sealer.content_key(),
            attachment_relay: self.relay,
        };
        let continued = match last {
            Some(last) if !rotating => {
                snapshot::continued(&source, ctx.database, &roster, last, &cut.manifest).await?
            }
            _ => BTreeSet::new(),
        };
        let owned = OwnedDatabase {
            database_id: ctx.database_id.clone(),
            creation_id: cut.manifest.creation_id.clone(),
        };
        let prior_selected = if rotating { None } else { self.last };
        let (_, bytes, latest) =
            staged_scope.prepare_cut(&owned, &cut, &roster, prior_selected, |id, _, _| {
                continued.contains(id)
            })?;
        let cut = Arc::new(cut);
        let drops = if rotating {
            None
        } else {
            self.write.drop_count(&ctx.database_id).await?
        };
        (report.uploaded_files, report.uploaded_bytes) = self
            .files(
                &staged_scope.locator,
                &staged_write,
                &seed,
                &cut,
                index,
                rotating,
            )
            .await?;
        if rotating {
            let owner_row = roster
                .streams
                .first()
                .ok_or("direct R2 rotated roster missing owner stream")?;
            let key = db_key(&seed, &ctx.database_id)?;
            let sealed_reg = facts::seal_registration_at(
                &staged_scope.signer,
                &key,
                &staged_scope.locator,
                &ctx.database_id,
                new_prefix.as_deref(),
                &cut.manifest.creation_id,
                &cut.manifest.generation,
                owner_row,
            )?;
            let reg_kind = AnnouncementKind::Register {
                stream_tag: stream_tag(&owner_row.stream)?,
            };
            staged_write
                .publish_fact(&ctx.database_id, reg_kind, &sealed_reg)
                .await
                .map_err(String::from)?;
        }
        self.name(&staged_scope, &staged_write, &latest, &bytes, drops)
            .await?;
        if let (Some(expected_epoch), Some(prefix)) = (expected_epoch, new_prefix.as_deref()) {
            self.write
                .activate_prefix(&ctx.database_id, expected_epoch, prefix)
                .await
                .map_err(String::from)?;
        }
        report.seq = latest.revision;
        report.upload_ms = elapsed_ms(uploading);
        let taken = known::Taken {
            state: SnapshotState::Published,
            relay_base: self.relay,
            taken_at_ms: self.taken_at_ms,
            files: report.files,
            bytes: report.snapshot_bytes,
            manifest_blob_id: &latest.manifest_sha256,
            seq: latest.revision,
            through: &cut.through,
            device: ctx.identity.stream,
        };
        known::record(ctx, &taken);
        let named = clear::Named {
            latest,
            manifest: cut.manifest.clone(),
            prefix: new_prefix,
        };
        Ok((report, Some(named)))
    }

    /// List the record files, which stay on the attachment relay, and make sure that it holds
    /// each. Returns the sealed index that finds them, empty when there are none.
    async fn attachments(
        &self,
        cut: CapturedOwnerSnapshot,
    ) -> Result<(CapturedOwnerSnapshot, Vec<u8>), String> {
        if !cut.links.linked {
            return Ok((cut, Vec::new()));
        }
        let ctx = self.ctx;
        let client = RelayClient::for_host(ctx.host, self.relay)?;
        attachment_missing::repair(ctx, &cut.cut).await?;
        let list = self.last.map(|last| native_list(&last.manifest));
        let prior = match list.filter(|list| list.version == attachment_index::VERSION) {
            Some(list) => {
                let locator = self.write.owner_locator();
                let key = ctx.sealer.content_key();
                let generation = &cut.manifest.generation;
                fetch_index_at(
                    self.read,
                    locator,
                    self.write.prefix(),
                    key,
                    &ctx.database_id,
                    generation,
                    &list,
                )
                .await?
            }
            None => Default::default(),
        };
        let CapturedOwnerSnapshot {
            cut,
            mut manifest,
            through,
            links,
            target,
        } = cut;
        let chunked = attachment_chunks::live(&links);
        let files = &mut manifest.files;
        let (cut, mut publication) = attachment_publish::prepare_from(
            ctx,
            &client,
            cut,
            None,
            files,
            links,
            (prior, Default::default()),
        )
        .await?;
        attachment_chunks::include(ctx, &client, chunked, &publication.bytes, files).await?;
        let cut = publication.seed(ctx, &client, cut).await?;
        let resolved = CapturedOwnerSnapshot {
            cut,
            manifest,
            through,
            links: attachment_links::Cut {
                linked: true,
                live: None,
            },
            target,
        };
        Ok((resolved, publication.bytes))
    }

    /// Upload the files that the last snapshot does not hold (or all files for a rotated prefix).
    /// Returns their number and bytes.
    async fn files(
        &self,
        locator: &str,
        write: &DirectWriter,
        seed: &Zeroizing<[u8; 32]>,
        cut: &Arc<CapturedOwnerSnapshot>,
        index: Vec<u8>,
        upload_all: bool,
    ) -> Result<(usize, u64), String> {
        let mut held: BTreeSet<&str> = if upload_all {
            BTreeSet::new()
        } else {
            self.last
                .into_iter()
                .flat_map(|last| &last.manifest.files)
                .filter(|file| is_stored(file))
                .map(|file| file.blob_id.as_str())
                .collect()
        };
        let files = cut.manifest.files.iter();
        let wanted: Vec<_> = files
            .filter(|file| is_stored(file) && held.insert(file.blob_id.as_str()))
            .collect();
        let sent = (wanted.len(), wanted.iter().map(|file| file.bytes).sum());
        let (room, index) = (&Semaphore::new(ROOM as usize), &Arc::new(index));
        let prefix_owned = write.prefix().map(str::to_owned);
        let sends: Vec<_> = wanted
            .into_iter()
            .map(|file| {
                let prefix_owned = prefix_owned.clone();
                async move {
                    let size = u32::try_from(file.bytes >> 20).unwrap_or(ROOM);
                    let _room = room
                        .acquire_many(size.saturating_add(1).min(ROOM))
                        .await
                        .map_err(|_| "direct R2 snapshot upload stopped")?;
                    let (seed, cut, index) = (seed.clone(), Arc::clone(cut), Arc::clone(index));
                    let id = self.ctx.database_id.clone();
                    let entry = file.clone();
                    let prefix_for_worker = prefix_owned.clone();
                    let (object, bytes) = tokio::task::spawn_blocking(move || {
                        let scope = SnapshotScope::from_seed(&seed).with_prefix(prefix_for_worker);
                        let generation = &cut.manifest.generation;
                        if entry.path == attachment_index::PATH {
                            scope.seal_file(&id, generation, &entry, &index)
                        } else {
                            scope.prepare_file(&id, generation, &cut.cut, &entry)
                        }
                    })
                    .await
                    .map_err(|_| "direct R2 snapshot file worker stopped")??;
                    let generation = &cut.manifest.generation;
                    let target = target_of_at(
                        locator,
                        prefix_owned.as_deref(),
                        &self.ctx.database_id,
                        generation,
                        &object,
                    )?;
                    // The object is the same on every attempt, so its request is too.
                    let request = object.as_str().rsplit('/').next().unwrap_or_default();
                    let put = write.put_exact(target, WriteCondition::CreateOnly, request, &bytes);
                    let Err(error) = put.await.and_then(WriteOutcome::into_receipt) else {
                        return Ok(());
                    };
                    // An earlier snapshot may have sealed the same file another way. That object
                    // serves as well, once it is seen to hold these bytes.
                    let key = self.ctx.sealer.content_key();
                    match fetch(self.read, &object, file).await {
                        Ok(raw) if opens(&object, key, file, &raw) => Ok(()),
                        _ => Err(error),
                    }
                }
            })
            .collect();
        stream::iter(sends)
            .buffer_unordered(FILES_AT_ONCE)
            .try_collect::<()>()
            .await?;
        Ok(sent)
    }

    /// Upload the manifest, then the signed fact that makes it the newest one.
    async fn name(
        &self,
        scope: &SnapshotScope<'_>,
        write: &DirectWriter,
        latest: &LatestSnapshot,
        manifest: &[u8],
        drops: Option<u64>,
    ) -> Result<(), String> {
        let id = &self.ctx.database_id;
        let target = WriteTarget::Manifest {
            database_id: id.clone(),
            generation: latest.generation.clone(),
            manifest_id: latest.manifest_id.clone(),
        };
        write
            .put_exact(
                target,
                WriteCondition::CreateOnly,
                &latest.manifest_id,
                manifest,
            )
            .await?
            .into_receipt()?;
        let key = db_key(scope.seed, id)?;
        let fact = facts::seal_snapshot_at(
            &scope.signer,
            &key,
            &scope.locator,
            id,
            write.prefix(),
            latest,
        )?;
        let kind = owner::announcement(latest);
        if let Some(journal) = self.first {
            owner::keep(journal, &kind, &fact)?;
        }
        write.publish_snapshot_fact(id, kind, &fact, drops).await
    }
}

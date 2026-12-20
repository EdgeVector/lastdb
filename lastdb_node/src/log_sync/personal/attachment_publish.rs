//! Publish the references that replace native file-store runs. The signed manifest
//! keeps every attachment live independently of log trimming. An older or local-only
//! file without a usable upload is seeded once on the normal attachment route.

use super::attachment_index::{self as index, Row, Source};
use super::snapshot_manifest::{FileEntry, MANIFEST_LIMIT};
use super::{attachment_cache, recovery_inventory, snapshot_known, Ctx};
use crate::host::cloud_sync::SnapshotState;
use crate::log_sync::relay::RelayClient;
use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use std::collections::{BTreeMap, BTreeSet};
use zeroize::Zeroizing;

#[derive(Default)]
pub(super) struct Publication {
    pub(super) bytes: Vec<u8>,
    pub(super) seeded: usize,
    pub(super) seeded_bytes: u64,
    missing: BTreeSet<String>,
}

async fn previous(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    head: Option<&mutation_log::SnapshotBody>,
    pending: Option<&super::snapshot_pending::Plan>,
) -> Result<(Vec<Row>, Vec<u8>), String> {
    let Some(head) = head else {
        return Ok(Default::default());
    };
    let list = recovery_inventory::previous_manifest(ctx, client, head, pending).await?;
    if list.version != index::VERSION {
        return Ok(Default::default());
    }
    Ok(
        index::load(client, &ctx.database_id, ctx.sealer.content_key(), &list)
            .await?
            .unwrap_or_default(),
    )
}

struct Inventory {
    held: BTreeMap<String, u64>,
    sources: BTreeMap<String, Source>,
    hints: BTreeMap<String, Source>,
    rows: Vec<Row>,
    encoded: u64,
    publication: Publication,
}

impl Inventory {
    async fn add(
        &mut self,
        ctx: &Ctx<'_>,
        client: &RelayClient,
        path: String,
        sealed: Vec<u8>,
    ) -> Result<(), String> {
        let sha = index::digest(&sealed);
        let len = sealed.len() as u64;
        let usable = |s: &Source| s.bytes == len && self.held.get(&s.blob_id) == Some(&len);
        let existing = self.sources.get(&sha).filter(|s| usable(s)).cloned();
        // A hint alone cannot authorize removal of a previous snapshot or log.
        // Check a newly referenced upload on its first inclusion, then carry
        // that reference forward from the verified, signed snapshot.
        let existing = if existing.is_some() {
            existing
        } else if let Some(hint) = self
            .hints
            .remove(&sha)
            .filter(usable)
            .or_else(|| attachment_cache::lookup(ctx, &sha).filter(usable))
        {
            let proof = Row {
                path: path.clone(),
                sealed_sha256: sha.clone(),
                source: hint,
            };
            if let Some(bytes) = client
                .snapshot_object(&ctx.database_id, &proof.source.blob_id, len)
                .await?
            {
                index::open_row(&ctx.database_id, ctx.sealer.content_key(), &proof, &bytes)?;
                Some(proof.source)
            } else {
                None
            }
        } else {
            None
        };
        let mut source = if let Some(source) = existing {
            source
        } else {
            if self.held.get(&sha) == Some(&len) {
                let read = client.blob_get_bytes(&ctx.database_id, &sha, len).await?;
                if read != sealed {
                    return Err("attachment verification failed".into());
                }
            } else {
                // No PUT until both the bounded index and manifest fit and
                // the exact retry bytes have reached durable local storage.
                self.publication.missing.insert(sha.clone());
                self.held.insert(sha.clone(), len);
            }
            Source {
                blob_id: sha.clone(),
                bytes: len,
                file_name: if client.uses_named_files() && self.publication.missing.contains(&sha) {
                    Some(super::attachment_name::for_snapshot(
                        ctx.sealer.content_key(),
                        &ctx.database_id,
                        &path,
                    )?)
                } else {
                    None
                },
                position: None,
            }
        };
        if !client.uses_named_files() {
            source.file_name = None;
        }
        self.sources.insert(sha.clone(), source.clone());
        let row = Row {
            path,
            sealed_sha256: sha,
            source,
        };
        self.encoded += serde_json::to_vec(&row)
            .map_err(|_| "cannot encode attachment reference")?
            .len() as u64
            + u64::from(!self.rows.is_empty());
        if self.encoded > MANIFEST_LIMIT {
            return Err(format!(
                "{}: attachment index exceeds the snapshot size limit",
                super::snapshot_upload::TOO_LARGE
            ));
        }
        self.rows.push(row);
        Ok(())
    }
}

/// Stream a bounded number of rows from the pinned cut, including files held
/// by local paths. The reader never reopens a mutable user file.
pub(super) async fn prepare(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cut: DatabaseSnapshot,
    head: Option<&mutation_log::SnapshotBody>,
    files: &mut Vec<FileEntry>,
    linked: bool,
    pending: Option<&mut super::snapshot_pending::Plan>,
) -> Result<(DatabaseSnapshot, Publication), String> {
    if !linked {
        return Ok((cut, Publication::default()));
    }
    progress(ctx, "checking attachment references".into());
    let prior = previous(ctx, client, head, pending.as_deref()).await?;
    let retry = pending
        .map(|p| std::mem::take(&mut p.attachments))
        .unwrap_or_default();
    let mut inventory = Inventory {
        held: client.blob_list(&ctx.database_id).await?,
        sources: prior
            .0
            .iter()
            .map(|r| (r.sealed_sha256.clone(), r.source.clone()))
            .collect(),
        hints: retry
            .0
            .iter()
            .map(|r| (r.sealed_sha256.clone(), r.source.clone()))
            .collect(),
        encoded: 2 + disk_format::versions::ENVELOPE_OVERHEAD,
        rows: Vec::new(),
        publication: Publication::default(),
    };
    let mut reader = Reader::start(ctx, cut);
    let mut examined = 0;
    while let Some((path, sealed)) = reader.rx.recv().await {
        examined += sealed.len() as u64;
        inventory.add(ctx, client, path, sealed).await?;
        progress(
            ctx,
            format!(
                "checked {} attachment references, {examined} bytes",
                inventory.rows.len()
            ),
        );
    }
    let cut = reader.finish().await?;
    let reuse = if prior.0 == inventory.rows && !prior.1.is_empty() {
        prior
    } else {
        retry
    };
    inventory.publication.bytes = index::include(
        &ctx.database_id,
        ctx.sealer.content_key(),
        &inventory.rows,
        reuse,
        files,
    )?;
    Ok((cut, inventory.publication))
}

fn progress(ctx: &Ctx<'_>, message: String) {
    snapshot_known::mark(ctx, SnapshotState::InProgress, Some(message));
}

/// The second pass is necessary only when the snapshot must seed missing
/// attachment bytes. Read them again from the same immutable publication.
impl Publication {
    pub(super) async fn seed(
        &mut self,
        ctx: &Ctx<'_>,
        client: &RelayClient,
        cut: DatabaseSnapshot,
    ) -> Result<DatabaseSnapshot, String> {
        if self.missing.is_empty() {
            return Ok(cut);
        }
        let total = self.missing.len();
        let mut reader = Reader::start(ctx, cut);
        while let Some((path, sealed)) = reader.rx.recv().await {
            if self.missing.is_empty() {
                continue;
            }
            let sha = index::digest(&sealed);
            if !self.missing.remove(&sha) {
                continue;
            }
            progress(
                ctx,
                format!("uploading attachment {} of {total}", self.seeded + 1),
            );
            let len = sealed.len() as u64;
            let original = if client.uses_named_files() {
                let name = super::attachment_name::for_snapshot(
                    ctx.sealer.content_key(),
                    &ctx.database_id,
                    &path,
                )?;
                let home = ctx.host.home.clone();
                let db = ctx.database_id.clone();
                let id = sha.clone();
                let (source, original) = tokio::task::spawn_blocking(move || {
                    let root = super::attachment_name::ensure_root(&home, &db)?;
                    let source = super::file_store::keep(&root, &name, &id, &sealed)?;
                    Ok::<_, String>((source, sealed))
                })
                .await
                .map_err(|_| "the file staging worker stopped")??;
                client.blob_put(&ctx.database_id, &sha, &source).await?;
                original
            } else {
                client
                    .put_attachment_bytes(&ctx.database_id, &sha, &sealed)
                    .await?;
                sealed
            };
            if client.blob_get_bytes(&ctx.database_id, &sha, len).await? != original {
                return Err("attachment verification failed".into());
            }
            self.seeded += 1;
            self.seeded_bytes += len;
            progress(
                ctx,
                format!(
                    "verified {} of {total} attachment uploads, {} bytes",
                    self.seeded, self.seeded_bytes
                ),
            );
        }
        let cut = reader.finish().await?;
        if !self.missing.is_empty() {
            return Err("a planned attachment is missing from the paused snapshot".into());
        }
        Ok(cut)
    }
}

struct Reader {
    rx: tokio::sync::mpsc::Receiver<(String, Vec<u8>)>,
    task: tokio::task::JoinHandle<Result<DatabaseSnapshot, String>>,
}

impl Reader {
    fn start(ctx: &Ctx<'_>, cut: DatabaseSnapshot) -> Self {
        let key = Zeroizing::new(*ctx.sealer.content_key());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let task = tokio::task::spawn_blocking(move || {
            cut.visit_file_rows(&key, |path, sealed| {
                tx.blocking_send((path.to_owned(), sealed.to_vec()))
                    .map_err(|_| "snapshot upload stopped".to_owned())
            })?;
            Ok(cut)
        });
        Self { rx, task }
    }

    async fn finish(self) -> Result<DatabaseSnapshot, String> {
        self.task
            .await
            .map_err(|_| "snapshot file inventory stopped")?
    }
}

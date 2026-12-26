//! Publish the references that replace native file-store runs. The signed manifest
//! keeps every attachment live independently of log trimming. An older or local-only
//! file without a usable upload is seeded once on the normal attachment route.

use super::attachment_index::{self as index, Position, Row, Source};
use super::snapshot_manifest::{FileEntry, MANIFEST_LIMIT};
use super::{attachment_cache, recovery_inventory, snapshot_known, Ctx};
use crate::host::cloud_sync::SnapshotState;
use crate::log_sync::relay::RelayClient;
use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use std::collections::BTreeMap;
use zeroize::Zeroizing;

#[derive(Default)]
pub(super) struct Publication {
    pub(super) bytes: Vec<u8>,
    pub(super) seeded: usize,
    pub(super) seeded_bytes: u64,
    missing: BTreeMap<String, Option<String>>,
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

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Version {
    Legacy,
    Signed(String, String, u64),
    Native(String),
}

type SourceKey = (String, Version);

fn source_key(sha: &str, path: &str, position: Option<&Position>, named: bool) -> SourceKey {
    let version = if !named {
        Version::Legacy
    } else if let Some(p) = position {
        Version::Signed(p.signer.clone(), p.stream.clone(), p.seq)
    } else {
        Version::Native(path.to_owned())
    };
    (sha.to_owned(), version)
}

fn sources(rows: &[Row], named: bool) -> BTreeMap<SourceKey, Source> {
    rows.iter()
        .map(|r| {
            let key = source_key(&r.sealed_sha256, &r.path, r.source.position.as_ref(), named);
            (key, r.source.clone())
        })
        .collect()
}

struct Inventory {
    held: BTreeMap<String, u64>,
    unavailable: BTreeMap<String, Option<String>>,
    contents: BTreeMap<String, String>,
    sources: BTreeMap<SourceKey, Source>,
    hints: BTreeMap<SourceKey, Source>,
    native_names: BTreeMap<(String, u64), String>,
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
        position: Option<Position>,
    ) -> Result<(), String> {
        let sha = index::digest(&sealed);
        let len = sealed.len() as u64;
        let named = client.uses_named_files();
        let key = source_key(&sha, &path, position.as_ref(), named);
        let usable = |s: &Source| s.bytes == len && self.held.get(&s.blob_id) == Some(&len);
        let mut existing = self.sources.get(&key).filter(|s| usable(s)).cloned();
        if existing.is_none() {
            let mut hint = self.hints.remove(&key).filter(usable);
            if hint.is_none() && (!named || position.is_some()) {
                hint = attachment_cache::lookup(
                    ctx,
                    &sha,
                    position.as_ref(),
                    named,
                    self.contents.get(&path),
                )
                .await
                .filter(usable);
            }
            if let Some(source) = hint {
                let proof = Row {
                    path: path.clone(),
                    sealed_sha256: sha.clone(),
                    content_sha256: None,
                    source,
                };
                if named {
                    existing = Some(proof.source);
                } else if let Some(bytes) = client
                    .snapshot_object(&ctx.database_id, &proof.source.blob_id, len)
                    .await?
                {
                    index::open_row(&ctx.database_id, ctx.sealer.content_key(), &proof, &bytes)?;
                    existing = Some(proof.source);
                }
            }
        }
        // An older snapshot can have a native seed even for a signed write
        // whose upload was unavailable. Carry it only for that same path.
        if existing.is_none() && named && position.is_some() {
            existing = self
                .sources
                .get(&source_key(&sha, &path, None, true))
                .filter(|s| usable(s))
                .cloned();
        }
        let mut source = if let Some(source) = existing {
            source
        } else {
            self.native_source(ctx, &path, &sha, len, named)?
        };
        if !named {
            source.file_name = None;
            self.sources.insert(key, source.clone());
            self.held.insert(source.blob_id.clone(), len);
        }
        self.push(Row {
            path,
            sealed_sha256: sha,
            content_sha256: None,
            source,
        })
    }

    fn native_source(
        &mut self,
        ctx: &Ctx<'_>,
        path: &str,
        sha: &str,
        len: u64,
        named: bool,
    ) -> Result<Source, String> {
        // One native ciphertext can serve multiple records in the same
        // database. Preserve its first authenticated name across cuts.
        // Signed positions above always retain their independent versions.
        let file_name = if self.held.get(sha) == Some(&len) {
            self.native_names.get(&(sha.to_owned(), len)).cloned()
        } else if let Some(name) = self.publication.missing.get(sha) {
            name.clone()
        } else {
            // Stage one upload per digest only after the index and manifest fit.
            let name = if let Some(original) = self.unavailable.get(sha) {
                original.clone()
            } else if named {
                Some(super::attachment_name::for_snapshot(
                    ctx.sealer.content_key(),
                    &ctx.database_id,
                    path,
                )?)
            } else {
                None
            };
            self.publication
                .missing
                .insert(sha.to_owned(), name.clone());
            name
        };
        Ok(Source {
            blob_id: sha.to_owned(),
            bytes: len,
            file_name,
            position: None,
        })
    }

    fn push(&mut self, row: Row) -> Result<(), String> {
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
    links: super::attachment_links::Cut,
    pending: Option<&mut super::snapshot_pending::Plan>,
) -> Result<(DatabaseSnapshot, Publication), String> {
    if !links.linked {
        return Ok((cut, Publication::default()));
    }
    progress(ctx, "checking attachment references".into());
    let prior = previous(ctx, client, head, pending.as_deref()).await?;
    let retry = pending
        .map(|p| std::mem::take(&mut p.attachments))
        .unwrap_or_default();
    let named = client.uses_named_files();
    let checked = client.snapshot_inventory(&ctx.database_id).await?;
    let mut inventory = Inventory {
        held: checked.available,
        unavailable: checked.missing,
        contents: links
            .live
            .iter()
            .flatten()
            .map(|item| (item.path.clone(), item.marker.sha256.clone()))
            .collect(),
        sources: sources(&prior.0, named),
        hints: sources(&retry.0, named),
        native_names: prior
            .0
            .iter()
            .chain(&retry.0)
            .map(|row| &row.source)
            .filter(|s| named && s.position.is_none())
            .filter_map(|s| Some(((s.blob_id.clone(), s.bytes), s.file_name.clone()?)))
            .collect(),
        encoded: 2 + disk_format::versions::ENVELOPE_OVERHEAD,
        rows: Vec::new(),
        publication: Publication::default(),
    };
    let mut reader = Reader::start(ctx, cut, named);
    let mut examined = 0;
    while let Some((path, sealed, position)) = reader.rx.recv().await {
        // Linked publication retains the original transfer chunks.
        if links.live.is_some() && fold_db::storage::file_chunks::is_chunk_path(&path) {
            continue;
        }
        examined += sealed.len() as u64;
        inventory.add(ctx, client, path, sealed, position).await?;
        progress(
            ctx,
            format!(
                "checked {} attachment references, {examined} bytes",
                inventory.rows.len()
            ),
        );
    }
    let cut = reader.finish().await?;
    if let Some(live) = links.live {
        inventory.rows = super::attachment_links::complete(
            ctx,
            client,
            live,
            inventory.rows,
            prior.0.clone(),
            crate::log_sync::blob_transfer::FileInventory {
                available: inventory.held,
                missing: inventory.unavailable,
            },
            head,
        )
        .await?;
    }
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
    pub(super) fn needs_upload(&self) -> bool {
        !self.missing.is_empty()
    }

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
        let mut reader = Reader::start(ctx, cut, false);
        while let Some((_, sealed, _)) = reader.rx.recv().await {
            if self.missing.is_empty() {
                continue;
            }
            let sha = index::digest(&sealed);
            let Some(name) = self.missing.remove(&sha) else {
                continue;
            };
            progress(
                ctx,
                format!("uploading attachment {} of {total}", self.seeded + 1),
            );
            let len = sealed.len() as u64;
            // The pinned cut already carries these sealed bytes. Stream one
            // row at a time without leaving a second file on the source disk.
            client
                .put_attachment_bytes(&ctx.database_id, &sha, &sealed, name.as_deref())
                .await?;
            client.check_attachment(&ctx.database_id, &sha, len).await?;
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
    rx: tokio::sync::mpsc::Receiver<(String, Vec<u8>, Option<Position>)>,
    task: tokio::task::JoinHandle<Result<DatabaseSnapshot, String>>,
}

impl Reader {
    fn start(ctx: &Ctx<'_>, cut: DatabaseSnapshot, named: bool) -> Self {
        let key = Zeroizing::new(*ctx.sealer.content_key());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let task = tokio::task::spawn_blocking(move || {
            let forward = |path: &str, sealed: &[u8], position| {
                tx.blocking_send((path.to_owned(), sealed.to_vec(), position))
                    .map_err(|_| "snapshot upload stopped".to_owned())
            };
            if named {
                cut.visit_versioned_file_rows(&key, |path, sealed, stamp| {
                    let position = stamp.map(|s| Position {
                        signer: s.signer,
                        stream: s.stream,
                        seq: s.seq,
                    });
                    forward(path, sealed, position)
                })?;
            } else {
                cut.visit_file_rows(&key, |path, sealed| forward(path, sealed, None))?;
            }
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

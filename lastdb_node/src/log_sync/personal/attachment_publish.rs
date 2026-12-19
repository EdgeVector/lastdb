//! Publish the references that replace native file-store runs. The signed manifest
//! keeps every attachment live independently of log trimming. An older or local-only
//! file without a usable upload is seeded once on the normal attachment route.

use super::attachment_index::{self as index, Row, Source};
use super::snapshot_manifest::FileEntry;
use super::{attachment_cache, recovery_inventory, Ctx};
use crate::log_sync::relay::RelayClient;
use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use std::collections::BTreeMap;
use zeroize::Zeroizing;

#[derive(Default)]
pub(super) struct Publication {
    pub(super) bytes: Vec<u8>,
    pub(super) seeded: usize,
    pub(super) seeded_bytes: u64,
}

async fn previous(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    head: Option<&mutation_log::SnapshotBody>,
) -> Result<(Vec<Row>, Vec<u8>), String> {
    let Some(head) = head else {
        return Ok(Default::default());
    };
    let list = recovery_inventory::previous_manifest(ctx, client, head).await?;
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
    rows: Vec<Row>,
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
        } else if let Some(hint) = attachment_cache::lookup(ctx, &sha).filter(usable) {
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
        let source = if let Some(source) = existing {
            source
        } else {
            if self.held.get(&sha) != Some(&len) {
                client
                    .put_attachment_bytes(&ctx.database_id, &sha, &sealed)
                    .await?;
                // Before replacing a legacy backup, read the newly seeded object
                // using the ordinary verified download path.
                let read = client.blob_get_bytes(&ctx.database_id, &sha, len).await?;
                if read != sealed {
                    return Err("attachment verification failed".into());
                }
                self.held.insert(sha.clone(), len);
                self.publication.seeded += 1;
                self.publication.seeded_bytes += len;
            }
            Source {
                blob_id: sha.clone(),
                bytes: len,
                position: None,
            }
        };
        self.sources.insert(sha.clone(), source.clone());
        self.rows.push(Row {
            path,
            sealed_sha256: sha,
            source,
        });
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
) -> Result<(DatabaseSnapshot, Publication), String> {
    if !linked {
        return Ok((cut, Publication::default()));
    }
    let prior = previous(ctx, client, head).await?;
    let mut inventory = Inventory {
        held: client.blob_list(&ctx.database_id).await?,
        sources: prior
            .0
            .iter()
            .map(|r| (r.sealed_sha256.clone(), r.source.clone()))
            .collect(),
        rows: Vec::new(),
        publication: Publication::default(),
    };
    let key = Zeroizing::new(*ctx.sealer.content_key());
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let task = tokio::task::spawn_blocking(move || {
        cut.visit_file_rows(&key, |path, sealed| {
            tx.blocking_send((path.to_owned(), sealed.to_vec()))
                .map_err(|_| "snapshot upload stopped".to_owned())
        })?;
        Ok::<_, String>(cut)
    });
    while let Some((path, sealed)) = rx.recv().await {
        inventory.add(ctx, client, path, sealed).await?;
    }
    let cut = task
        .await
        .map_err(|_| "snapshot file inventory stopped")??;
    inventory.publication.bytes = index::include(
        &ctx.database_id,
        ctx.sealer.content_key(),
        &inventory.rows,
        prior,
        files,
    )?;
    Ok((cut, inventory.publication))
}

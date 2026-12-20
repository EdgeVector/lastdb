//! Recover files only after checking the exact signed reference. No local
//! read error, denied request or bad checksum can be interpreted as absence.
use super::attachment_index::{self as index, Row, Source};
use super::{attachment_missing, attachment_name, file_store, files, snapshot_state, Ctx};
use crate::log_sync::blob_transfer::FileInventory;
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;
use fold_db::storage::disk_pack::snapshot::{seal_file_row, LiveFileRef};
use std::collections::BTreeMap;
use std::path::Path;
use zeroize::Zeroizing;

pub(super) const RECUT: &str = "a file version changed during snapshot repair";
const LOCAL: &str = "cannot verify the local file for snapshot repair";
const INVALID: &str = "a file no longer matches its authenticated attachment";

pub(super) struct Unavailable {
    pub item: LiveFileRef,
    pub references: Vec<Row>,
}

enum Local {
    Stored(Box<Row>, Vec<u8>),
    Original(Vec<u8>),
    Absent,
}

fn read_local(
    root: &Path,
    db: &str,
    key: &[u8; 32],
    original: Option<&Path>,
    pending: &Unavailable,
) -> Result<Local, String> {
    let marker = &pending.item.marker;
    for row in &pending.references {
        let source = &row.source;
        if let Some(name) = source.file_name.as_deref() {
            if let Some(path) = file_store::find(root, name, &source.blob_id, source.bytes)? {
                let bytes = disk::read_limited(&path, source.bytes as usize)
                    .map_err(|_| LOCAL)?
                    .ok_or(LOCAL)?;
                let _plain = Zeroizing::new(index::open_plain(db, key, row, &bytes, marker)?);
                return Ok(Local::Stored(Box::new(row.clone()), bytes));
            }
        }
    }
    let Some(path) = original else {
        if pending.references.is_empty() {
            return Err("missing local reference for an unverified attachment".into());
        }
        return Ok(Local::Absent);
    };
    match std::fs::canonicalize(path) {
        Ok(resolved) if resolved == path => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Local::Absent),
        _ => return Err(LOCAL.into()),
    }
    let raw = disk::read_file_limited(path, marker.size_bytes as usize, false)
        .map_err(|_| LOCAL)?
        .ok_or(RECUT)?;
    let plain = Zeroizing::new(raw);
    if !files::is_file_of(&plain, marker) {
        return Err(INVALID.into());
    }
    Ok(Local::Original(seal_file_row(key, &plain)?))
}

async fn local(ctx: &Ctx<'_>, pending: Unavailable) -> Result<(Unavailable, Local), String> {
    let item = &pending.item;
    // The preserved first snapshot may predate edits to this record. Use
    // only its own local catalog and verify the exact bytes against the cut.
    let original = if let Some(path) = &item.original {
        Some(path.clone())
    } else {
        let schema = attachment_missing::schema(ctx, item)?;
        ctx.store
            .record_file_view(&schema, &item.key)
            .await
            .map_err(|_| LOCAL)?
            .filter(|v| v.path == item.path && v.marker == item.marker)
            .ok_or(RECUT)?
            .linked
    };
    let root = snapshot_state::dir(&ctx.host.home, &ctx.database_id);
    let db = ctx.database_id.clone();
    let key = Zeroizing::new(*ctx.sealer.content_key());
    tokio::task::spawn_blocking(move || {
        let found = read_local(&root, &db, &key, original.as_deref(), &pending)?;
        Ok((pending, found))
    })
    .await
    .map_err(|_| "local attachment resolver stopped")?
}

async fn present(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    pending: &Unavailable,
) -> Result<Option<Row>, String> {
    for row in &pending.references {
        let source = &row.source;
        if client
            .attachment_present(&ctx.database_id, &source.blob_id, source.bytes)
            .await?
        {
            return Ok(Some(row.clone()));
        }
    }
    Ok(None)
}

/// A linked original has no native byte row. Recreate the ordinary sealed
/// snapshot representation once, using the same name for equal seeded bytes.
fn seed(
    ctx: &Ctx<'_>,
    item: &LiveFileRef,
    bytes: &[u8],
    sources: &mut BTreeMap<String, Source>,
    inventory: &FileInventory,
    named: bool,
) -> Result<Row, String> {
    let id = index::digest(bytes);
    let source = if let Some(known) = sources.get(&id) {
        known.clone()
    } else {
        let name = if let Some(name) = inventory.missing.get(&id) {
            name.clone()
        } else if !named || inventory.available.contains_key(&id) {
            None
        } else {
            Some(attachment_name::for_snapshot(
                ctx.sealer.content_key(),
                &ctx.database_id,
                &item.path,
            )?)
        };
        let source = Source {
            blob_id: id.clone(),
            bytes: bytes.len() as u64,
            file_name: name,
            position: None,
        };
        sources.insert(id.clone(), source.clone());
        source
    };
    Ok(Row {
        path: item.path.clone(),
        sealed_sha256: id,
        content_sha256: None,
        source,
    })
}

pub(super) async fn finish(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    mut rows: Vec<Row>,
    missing: Vec<Unavailable>,
    mut inventory: FileInventory,
    head: Option<&mutation_log::SnapshotBody>,
) -> Result<Vec<Row>, String> {
    let mut sources: BTreeMap<_, _> = rows
        .iter()
        .filter(|r| r.source.position.is_none())
        .map(|r| (r.source.blob_id.clone(), r.source.clone()))
        .collect();
    let mut recut = false;
    for pending in missing {
        if let Some(row) = present(ctx, client, &pending).await? {
            rows.push(row);
            continue;
        }
        let (pending, found) = local(ctx, pending).await?;
        let (row, bytes) = match found {
            Local::Stored(row, bytes) => (*row, bytes),
            Local::Original(bytes) => (
                seed(
                    ctx,
                    &pending.item,
                    &bytes,
                    &mut sources,
                    &inventory,
                    client.uses_named_files(),
                )?,
                bytes,
            ),
            Local::Absent => {
                // A repair by another device wins over a missing notice.
                if let Some(row) = present(ctx, client, &pending).await? {
                    rows.push(row);
                    continue;
                }
                let streams = super::list_streams(ctx, client).await?.unwrap_or_default();
                let current = super::snapshot_entry::snapshot_head(ctx, client, &streams).await?;
                if current.as_ref().map(|(_, body)| body) != head {
                    return Err(RECUT.into());
                }
                if !client.uses_named_files() {
                    return Err("missing attachments need a relay with file references".into());
                }
                super::attachment_links::protect_missing(ctx)?;
                attachment_missing::mark(ctx, &pending.item).await?;
                recut = true;
                continue;
            }
        };
        // Save a private binding before issuing the PUT. A retry must
        // rediscover it even if the linked source disappeared after commit.
        if row.source.position.is_none() {
            super::attachment_cache::keep_seed(
                &ctx.host.home,
                &ctx.database_id,
                ctx.sealer.content_key(),
                &pending.item.marker.sha256,
                &row,
            )?;
        }
        let source = &row.source;
        if inventory.available.get(&source.blob_id) != Some(&source.bytes) {
            let name = inventory
                .missing
                .get(&source.blob_id)
                .unwrap_or(&source.file_name);
            client
                .put_attachment_bytes(&ctx.database_id, &source.blob_id, &bytes, name.as_deref())
                .await?;
            client
                .check_attachment(&ctx.database_id, &source.blob_id, source.bytes)
                .await?;
            inventory
                .available
                .insert(source.blob_id.clone(), source.bytes);
        }
        rows.push(row);
    }
    if recut {
        return Err(RECUT.into());
    }
    rows.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(rows)
}

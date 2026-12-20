//! Local hints from a native file row to its position-bound upload. A missing hint
//! costs one upload. The snapshot publisher still checks the relay inventory.

use std::path::{Path, PathBuf};

use fold_db::crypto::unified::{derive, open, seal};
use fold_db::storage::disk_pack::snapshot::seal_file_row;
use mutation_log::{EntryHeader, Hex32, SealOpener, SignedEntry};
use sha2::{Digest, Sha256};

use super::attachment_index::{Position, Source};
use super::{files, outgoing::Batch, snapshot_state::file_of, Ctx};
use crate::personal_seal::Sealer;
use crate::profile::private_fs as disk;

const DIRECTORY: &str = "attachment-hints";
const MAX_HINT: usize = 1024;
// One directory per first byte of the digest. A full directory can still refresh
// an existing hint without scanning the rest of the database.
const PER_DIRECTORY: usize = 256;

fn path(dir: &Path, digest: Hex32) -> PathBuf {
    let hex = digest.to_hex();
    dir.join(&hex[..2]).join(hex)
}

pub(super) fn lookup(ctx: &Ctx<'_>, sealed_sha256: &str) -> Option<Source> {
    let digest = Hex32::from_hex(sealed_sha256).ok()?;
    let dir = file_of(&ctx.host.home, &ctx.database_id, DIRECTORY);
    let stored = disk::read_limited(&path(&dir, digest), MAX_HINT).ok()??;
    let key = derive(ctx.sealer.content_key(), DIRECTORY, ctx.database.as_bytes());
    let bytes = open(&key, digest.as_bytes(), &stored).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn remember(
    dir: &Path,
    sealer: &Sealer,
    header: &EntryHeader,
    blob_id: String,
    bytes: u64,
    file_name: Option<String>,
    plain: &[u8],
) -> Option<()> {
    let row = seal_file_row(sealer.content_key(), plain).ok()?;
    let digest = Hex32::from_bytes(Sha256::digest(row).into());
    let target = path(dir, digest);
    if !target.exists()
        && std::fs::read_dir(target.parent()?)
            .is_ok_and(|entries| entries.take(PER_DIRECTORY).count() == PER_DIRECTORY)
    {
        return None;
    }
    let source = Source {
        blob_id,
        bytes,
        file_name,
        position: Some(Position {
            signer: header.signer.to_hex(),
            stream: header.stream.to_hex(),
            seq: header.seq,
        }),
    };
    let bytes = serde_json::to_vec(&source).ok()?;
    let key = derive(
        sealer.content_key(),
        DIRECTORY,
        header.database_id.as_bytes(),
    );
    let hint = seal(&key, digest.as_bytes(), &bytes).ok()?;
    if hint.len() > MAX_HINT {
        return None;
    }
    disk::write_private_with(&target, &hint, disk::Flush::None).ok()
}

/// The receiver has opened the envelope and checked its signed file marker.
pub(super) fn received(
    ctx: &Ctx<'_>,
    header: &EntryHeader,
    change: &crate::accepted_body::RecordChange,
    sealed: &[u8],
    plain: &[u8],
) -> Result<(), String> {
    let dir = file_of(&ctx.host.home, &ctx.database_id, DIRECTORY);
    let digest = files::sha256_hex(sealed);
    let file_name = if crate::log_sync::database_relay_url_by_id(ctx.host, &ctx.database_id)
        .is_some_and(|url| crate::log_sync::relay::RelayClient::named_files_at(&url))
    {
        let name = super::attachment_name::for_change(&ctx.sealer, header, change)?;
        let root = super::attachment_name::ensure_root(&ctx.host.home, &ctx.database_id)?;
        super::file_store::keep(&root, &name, &digest, sealed)?;
        Some(name)
    } else {
        None
    };
    let _ = remember(
        &dir,
        &ctx.sealer,
        header,
        digest,
        sealed.len() as u64,
        file_name,
        plain,
    );
    Ok(())
}

/// The sender's spool retires its sealed files immediately after this batch.
/// Read and open them one at a time off the async worker before confirmation.
pub(super) async fn sent(
    ctx: &Ctx<'_>,
    batch: &Batch,
    sources: &[fold_db::storage::disk_backup::accepted::EntryFile],
) {
    let dir = file_of(&ctx.host.home, &ctx.database_id, DIRECTORY);
    let sealer = ctx.sealer.clone();
    let pending: Vec<_> = batch
        .entries
        .iter()
        .filter_map(|entry| match entry {
            SignedEntry::Data { body, .. } if body.file.is_some() => Some(entry.header().clone()),
            _ => None,
        })
        .zip(sources.iter().cloned())
        .collect();
    let _ = tokio::task::spawn_blocking(move || {
        for (header, file) in pending {
            if file.bytes > fold_db::storage::MAX_RECORD_FILE_BYTES + files::ENVELOPE_OVERHEAD {
                continue;
            }
            let Ok(Some(sealed)) = disk::read_limited(&file.path, file.bytes as usize) else {
                continue;
            };
            if sealed.len() as u64 != file.bytes || files::sha256_hex(&sealed) != file.sha256 {
                continue;
            }
            if let Some(plain) = sealer.open(&header, &sealed) {
                drop(sealed);
                let name = file
                    .path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .filter(|s| relay_protocol::is_hex64(s))
                    .map(str::to_owned);
                let _ = remember(
                    &dir,
                    &sealer,
                    &header,
                    file.sha256,
                    file.bytes,
                    name,
                    &plain,
                );
            }
        }
    })
    .await;
}

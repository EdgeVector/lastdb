//! Save an authenticated reference to each confirmed named upload before
//! releasing its spool. Older uploads use best-effort native row hints.
//! The snapshot publisher checks the relay inventory before accepting either.

mod positions;
pub(super) use positions::{
    by_position, confirmed_upload, keep_position, keep_recovered, keep_seed, recovered, seed_for,
};

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use fold_db::crypto::unified::{derive, open, seal};
use fold_db::storage::disk_pack::snapshot::seal_file_row;
use mutation_log::{EntryHeader, Hex32, SealOpener, SignedEntry};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::attachment_index::{Position, Source, MAX_BYTES};
use super::attachment_name::Transfer;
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

/// A native row can occur in more than one signed write. A content-only
/// hint would replace both of their addresses with whichever arrived last.
fn hint_key(digest: Hex32, position: &Position) -> Hex32 {
    let mut hash = Sha256::new();
    hash.update(b"lastdb/attachment-hint/v1");
    hash.update(digest.as_bytes());
    hash.update(position.signer.as_bytes());
    hash.update(position.stream.as_bytes());
    hash.update(position.seq.to_be_bytes());
    Hex32::from_bytes(hash.finalize().into())
}

pub(super) async fn lookup(
    ctx: &Ctx<'_>,
    sealed_sha256: &str,
    position: Option<&Position>,
    named: bool,
    expected_content: Option<&String>,
) -> Option<Source> {
    let digest = Hex32::from_hex(sealed_sha256).ok()?;
    let content = expected_content.cloned();
    let position = position.cloned();
    let home = ctx.host.home.clone();
    let db = ctx.database_id.clone();
    let dir = file_of(&home, &db, DIRECTORY);
    let secret = Zeroizing::new(*ctx.sealer.content_key());
    let key = derive(ctx.sealer.content_key(), DIRECTORY, ctx.database.as_bytes());
    tokio::task::spawn_blocking(move || {
        if let Some(expected) = position.as_ref().filter(|_| named) {
            if let Ok(Some((sha, source))) = by_position(&home, &db, &secret, expected) {
                return (content.as_ref() == Some(&sha)
                    && source.position.as_ref() == Some(expected))
                .then_some(source);
            }
        }
        let read = |id: Hex32| -> Option<Source> {
            let stored = disk::read_limited(&path(&dir, id), MAX_HINT).ok()??;
            let bytes = open(&key, id.as_bytes(), &stored).ok()?;
            serde_json::from_slice(&bytes).ok()
        };
        match position {
            Some(expected) => read(hint_key(digest, &expected))
                // Older homes wrote one hint per content digest.
                .or_else(|| read(digest))
                .filter(|s| s.position.as_ref() == Some(&expected)),
            None => read(digest),
        }
    })
    .await
    .ok()
    .flatten()
}

fn remember(
    dir: &Path,
    sealer: &Sealer,
    header: &EntryHeader,
    blob_id: String,
    bytes: u64,
    file_name: Option<String>,
    digest: Hex32,
) -> Option<()> {
    let position = Position {
        signer: header.signer.to_hex(),
        stream: header.stream.to_hex(),
        seq: header.seq,
    };
    let digest = if file_name.is_some() {
        hint_key(digest, &position)
    } else {
        digest
    };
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
        position: Some(position),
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

/// The receiver has checked the signed marker and already sealed the native
/// row for this write. Hash that exact row without sealing the file again.
pub(super) fn received(
    ctx: &Ctx<'_>,
    header: &EntryHeader,
    change: &crate::accepted_body::RecordChange,
    sealed: &[u8],
    native: &[u8],
) -> Result<(), String> {
    let dir = file_of(&ctx.host.home, &ctx.database_id, DIRECTORY);
    let digest = files::sha256_hex(sealed);
    let file_name = if crate::log_sync::database_attachment_relay_url(ctx.host, &ctx.database_id)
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
        Hex32::from_bytes(Sha256::digest(native).into()),
    );
    Ok(())
}

/// A named upload retains the signed plaintext digest and the transfer digest.
/// Only the legacy snapshot path needs a reconstructed native checksum.
fn file_digest(
    sealer: &Sealer,
    entry: &SignedEntry,
    sealed: Vec<u8>,
    named: bool,
) -> Option<Hex32> {
    let SignedEntry::Data { header, body } = entry else {
        return None;
    };
    let payload = Zeroizing::new(sealer.open(header, &body.payload)?);
    let file = crate::accepted_body::parse(&payload).ok()?.file?;
    drop(payload);
    if file.cleared {
        return None;
    }
    // Chunked transfers name a small sealed JSON manifest as `body.file`.
    // `file.size` is the whole plaintext; `manifest_bytes` is the sealed length.
    if file.chunks.is_some() {
        return chunked_file_digest(sealer, header, body, &file, sealed, named);
    }
    if file.size?.checked_add(files::ENVELOPE_OVERHEAD)? != sealed.len() as u64 {
        return None;
    }
    if !named {
        if let Some(id) = file.sealed_sha256.as_deref() {
            return Hex32::from_hex(id).ok();
        }
    }
    let plain = Zeroizing::new(sealer.open(header, &sealed)?);
    drop(sealed);
    if file.content_sha256.as_deref()? != files::sha256_hex(&plain) {
        return None;
    }
    if named {
        return Hex32::from_hex(file.content_sha256.as_deref()?).ok();
    }
    let row = seal_file_row(sealer.content_key(), &plain).ok()?;
    Some(Hex32::from_bytes(Sha256::digest(row).into()))
}

fn chunked_file_digest(
    sealer: &Sealer,
    header: &mutation_log::EntryHeader,
    body: &mutation_log::DataBody,
    file: &disk_format::dto_store::AcceptedFileSectionRow<'_>,
    sealed: Vec<u8>,
    named: bool,
) -> Option<Hex32> {
    if file.manifest_bytes? != sealed.len() as u64 {
        return None;
    }
    if body.file.as_ref()?.to_hex() != files::sha256_hex(&sealed) {
        return None;
    }
    // Open the manifest so a corrupt envelope cannot confirm the upload.
    let plain = Zeroizing::new(sealer.open(header, &sealed)?);
    drop(sealed);
    if plain.is_empty() {
        return None;
    }
    // Named mode indexes the whole-file content digest; digest-only mode
    // keeps the transfer-manifest blob id already checked above.
    if named {
        Hex32::from_hex(file.content_sha256.as_deref()?).ok()
    } else {
        body.file
    }
}

fn sent_digest(sealer: &Sealer, entry: &SignedEntry, transfer: &Transfer) -> Option<Hex32> {
    let file = &transfer.file;
    if !(files::ENVELOPE_OVERHEAD..=MAX_BYTES).contains(&file.bytes) {
        return None;
    }
    let sealed = disk::read_limited(&file.path, file.bytes as usize).ok()??;
    if sealed.len() as u64 != file.bytes || files::sha256_hex(&sealed) != file.sha256 {
        return None;
    }
    file_digest(sealer, entry, sealed, transfer.name.is_some())
}

/// The sender's spool retires its sealed files immediately after this batch.
/// Check one at a time off the async worker before confirmation.
pub(super) async fn sent(
    ctx: &Ctx<'_>,
    batch: &Batch,
    sources: &[Transfer],
    mut confirmed: HashSet<String>,
) -> Result<(), String> {
    const INVALID: &str = "cannot verify the confirmed file from its spool";
    let home = ctx.host.home.clone();
    let db = ctx.database_id.clone();
    let dir = file_of(&home, &db, DIRECTORY);
    let sealer = ctx.sealer.clone();
    // Match each file-bearing entry to its primary transfer (body.file digest).
    // Chunk envelopes share the same entry and must not pair by list index.
    let pending: Vec<(SignedEntry, Transfer)> = batch
        .entries
        .iter()
        .filter_map(|entry| {
            let SignedEntry::Data { body, .. } = entry else {
                return None;
            };
            let digest = body.file.as_ref()?.to_hex();
            let transfer = sources.iter().find(|t| t.file.sha256 == digest)?.clone();
            Some((entry.clone(), transfer))
        })
        .collect();
    let required = !confirmed.is_empty();
    let creation = ctx.creation_entry_id.to_hex();
    let owner = ctx.owner_key();
    let result = tokio::task::spawn_blocking(move || {
        for (entry, transfer) in pending {
            if let Some(name) = &transfer.name {
                if !confirmed.remove(name) {
                    // A previous upload of this entry was already trimmed.
                    continue;
                }
                let digest = sent_digest(&sealer, &entry, &transfer).ok_or(INVALID)?;
                if transfer.linked {
                    super::attachment_links::protect(&crate::host::owned::Tables::data_dir(
                        &home, &db,
                    ))?;
                }
                let header = entry.header();
                let source = Source {
                    blob_id: transfer.file.sha256,
                    bytes: transfer.file.bytes,
                    file_name: transfer.name,
                    position: Some(Position {
                        signer: header.signer.to_hex(),
                        stream: header.stream.to_hex(),
                        seq: header.seq,
                    }),
                };
                keep_position(&home, &db, sealer.content_key(), &digest.to_hex(), &source)?;
                if header.signer == owner {
                    // Failure to save optional retirement evidence may leave a
                    // private copy. Never stall uploads or weaken a read check.
                    let _ = positions::remember_upload(
                        &home,
                        &db,
                        sealer.content_key(),
                        &creation,
                        &source,
                        &entry.id().to_hex(),
                    );
                }
                continue;
            }
            if let Some(digest) = sent_digest(&sealer, &entry, &transfer) {
                let file = transfer.file;
                let name = file
                    .path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .filter(|s| relay_protocol::is_hex64(s))
                    .map(str::to_owned);
                let _ = remember(
                    &dir,
                    &sealer,
                    entry.header(),
                    file.sha256,
                    file.bytes,
                    name,
                    digest,
                );
            }
        }
        if !confirmed.is_empty() {
            return Err(INVALID.to_owned());
        }
        Ok(())
    })
    .await;
    if required {
        result.map_err(|_| "the file confirmation worker stopped")??;
    }
    Ok(())
}

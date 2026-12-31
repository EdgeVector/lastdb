//! Download a chunked transfer: sealed manifest (`data.file`) plus each chunk envelope.

use mutation_log::DataBody;
use relay_protocol::is_hex64;
use sha2::{Digest, Sha256};

use super::super::body::Change;
use super::super::Ctx;
use super::file::FetchedFile;
use crate::log_sync::relay::RelayClient;

/// Downloaded chunks survive the start of the next receive turn after an interruption.
pub(in crate::log_sync::personal) const CHUNK_DIR: &str = "chunk-resume";

/// Fetch the sealed transfer manifest and every chunk envelope named by the body.
pub(super) async fn fetch(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    data: &DataBody,
    change: &Change,
) -> Result<FetchedFile, String> {
    let Change::Record(record) = change else {
        return Ok(FetchedFile::Ready(None));
    };
    let (Some(map), Some(digests), Some(sizes), Some(manifest_bytes)) = (
        record.chunks.as_ref(),
        record.transfer_blobs.as_ref(),
        record.transfer_bytes.as_ref(),
        record.manifest_bytes,
    ) else {
        return Err("a chunked transfer lacks its transfer digests".into());
    };
    if digests.len() != map.chunks.len()
        || sizes.len() != map.chunks.len()
        || digests.iter().any(|d| !is_hex64(d))
    {
        return Ok(FetchedFile::InvalidEntry(
            "a chunked transfer lists inconsistent blob digests",
        ));
    }
    let manifest = data
        .file
        .as_ref()
        .ok_or_else(|| "a record sets a file that its entry does not name".to_owned())?;
    let manifest_sha = manifest.to_hex();
    let incoming = ctx
        .host
        .home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(&ctx.database_id)
        .join(disk_format::layout::LOG_SYNC_INCOMING_DIR);
    std::fs::create_dir_all(&incoming)
        .map_err(|e| format!("cannot prepare incoming chunk dir: {e}"))?;
    let manifest_dest = incoming.join(&manifest_sha);
    let chunks = incoming.join(CHUNK_DIR);
    std::fs::create_dir_all(&chunks)
        .map_err(|e| format!("cannot prepare incoming chunk dir: {e}"))?;
    client
        .blob_get(
            &ctx.database_id,
            &manifest_sha,
            manifest_bytes,
            &manifest_dest,
        )
        .await
        .map_err(String::from)?;
    for (digest, &bytes) in digests.iter().zip(sizes.iter()) {
        let dest = chunks.join(digest);
        if resume_ok(&dest, digest, bytes) {
            continue;
        }
        let _ = std::fs::remove_file(&dest);
        client
            .blob_get(&ctx.database_id, digest, bytes, &dest)
            .await
            .map_err(String::from)?;
        if !resume_ok(&dest, digest, bytes) {
            let _ = std::fs::remove_file(&dest);
            return Err("a fetched chunk envelope does not match its digest".into());
        }
    }
    Ok(FetchedFile::Ready(Some(manifest_dest)))
}

fn resume_ok(path: &std::path::Path, digest: &str, bytes: u64) -> bool {
    let Ok(sealed) = std::fs::read(path) else {
        return false;
    };
    sealed.len() as u64 == bytes && hex_sha(&sealed) == digest
}

fn hex_sha(bytes: &[u8]) -> String {
    app_identity_crypto::hex_lower(&Sha256::digest(bytes))
}

/// Paths of the downloaded chunks belonging to this change.
pub(super) fn paths(ctx: &Ctx<'_>, change: &Change) -> Vec<std::path::PathBuf> {
    let Change::Record(record) = change else {
        return Vec::new();
    };
    let Some(digests) = record.transfer_blobs.as_ref() else {
        return Vec::new();
    };
    let dir = ctx
        .host
        .home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(&ctx.database_id)
        .join(disk_format::layout::LOG_SYNC_INCOMING_DIR)
        .join(CHUNK_DIR);
    digests
        .iter()
        .filter(|digest| is_hex64(digest))
        .map(|digest| dir.join(digest))
        .collect()
}

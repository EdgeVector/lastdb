//! Download a chunked transfer: sealed manifest (`data.file`) plus each chunk envelope.

use std::path::{Path, PathBuf};

use lastdb_api::TransferDirection;
use mutation_log::DataBody;
use relay_protocol::is_hex64;
use sha2::{Digest, Sha256};

use super::super::body::{Change, RecordFile};
use super::super::Ctx;
use super::file::FetchedFile;
use crate::log_sync::relay::RelayClient;
use crate::log_sync::transfer_progress;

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
    let content_sha = match &record.file {
        RecordFile::Put(marker) | RecordFile::Missing(marker) if is_hex64(&marker.sha256) => {
            Some(marker.sha256.clone())
        }
        _ => None,
    };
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
    let bytes_total = sizes
        .iter()
        .fold(manifest_bytes, |sum, &n| sum.saturating_add(n));
    let job = DownloadJob {
        client,
        database_id: &ctx.database_id,
        content_sha: content_sha.as_deref(),
        manifest_sha: &manifest_sha,
        manifest_bytes,
        manifest_dest: &manifest_dest,
        digests,
        sizes,
        chunks: &chunks,
        bytes_total,
    };
    job.run().await?;
    Ok(FetchedFile::Ready(Some(manifest_dest)))
}

struct DownloadJob<'a> {
    client: &'a RelayClient,
    database_id: &'a str,
    content_sha: Option<&'a str>,
    manifest_sha: &'a str,
    manifest_bytes: u64,
    manifest_dest: &'a Path,
    digests: &'a [String],
    sizes: &'a [u64],
    chunks: &'a Path,
    bytes_total: u64,
}

impl DownloadJob<'_> {
    async fn run(&self) -> Result<(), String> {
        let chunks_total = Some(self.digests.len() as u64 + 1);
        let mut watch = self.content_sha.map(|sha| {
            transfer_progress::Watch::start(
                sha,
                TransferDirection::Down,
                self.bytes_total,
                chunks_total,
            )
        });
        let result = match self.content_sha {
            Some(sha) => transfer_progress::scope(sha, self.download()).await,
            None => self.download().await,
        };
        if let Some(watch) = watch.as_mut() {
            watch.end(result.is_ok());
        }
        result
    }

    async fn download(&self) -> Result<(), String> {
        let mut base = 0u64;
        if let Some(sha) = self.content_sha {
            transfer_progress::begin_blob(sha, base);
        }
        self.client
            .blob_get(
                self.database_id,
                self.manifest_sha,
                self.manifest_bytes,
                self.manifest_dest,
            )
            .await?;
        base = base.saturating_add(self.manifest_bytes);
        if let Some(sha) = self.content_sha {
            transfer_progress::chunk_done(sha);
        }
        for (digest, &bytes) in self.digests.iter().zip(self.sizes.iter()) {
            self.fetch_one(&mut base, digest, bytes).await?;
        }
        Ok(())
    }

    async fn fetch_one(&self, base: &mut u64, digest: &str, bytes: u64) -> Result<(), String> {
        let dest = self.chunks.join(digest);
        if resume_ok(&dest, digest, bytes) {
            *base = base.saturating_add(bytes);
            if let Some(sha) = self.content_sha {
                transfer_progress::begin_blob(sha, *base);
                transfer_progress::chunk_done(sha);
            }
            return Ok(());
        }
        let _ = std::fs::remove_file(&dest);
        if let Some(sha) = self.content_sha {
            transfer_progress::begin_blob(sha, *base);
        }
        self.client
            .blob_get(self.database_id, digest, bytes, &dest)
            .await?;
        if !resume_ok(&dest, digest, bytes) {
            let _ = std::fs::remove_file(&dest);
            return Err("a fetched chunk envelope does not match its digest".into());
        }
        *base = base.saturating_add(bytes);
        if let Some(sha) = self.content_sha {
            transfer_progress::chunk_done(sha);
        }
        Ok(())
    }
}

fn resume_ok(path: &Path, digest: &str, bytes: u64) -> bool {
    let Ok(sealed) = std::fs::read(path) else {
        return false;
    };
    sealed.len() as u64 == bytes && hex_sha(&sealed) == digest
}

fn hex_sha(bytes: &[u8]) -> String {
    app_identity_crypto::hex_lower(&Sha256::digest(bytes))
}

/// Paths of the downloaded chunks belonging to this change.
pub(super) fn paths(ctx: &Ctx<'_>, change: &Change) -> Vec<PathBuf> {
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

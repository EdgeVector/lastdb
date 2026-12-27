//! Remember the signed transfer manifest of a received chunked file. The
//! receiver's native chunk rows are local, and its file path can differ from
//! the path another device published, so a later snapshot needs this reference.

use std::path::Path;

use fold_db::record_value::FileMarker;
use mutation_log::{EntryHeader, SealOpener};
use serde::Deserialize;
use zeroize::Zeroizing;

use super::super::attachment_index::{self as index, Position, Source};
use super::super::body::RecordChange;
use super::super::Ctx;

#[derive(Deserialize)]
struct Manifest {
    v: u8,
    size_bytes: u64,
    blob_id: String,
    chunks: Vec<Chunk>,
}

#[derive(Deserialize)]
struct Chunk {
    sealed_blob_id: String,
}

/// Save the verified manifest reference before the received file is applied.
/// Returns an invalid-entry reason when the manifest disagrees with the entry.
pub(in crate::log_sync::personal) fn remember(
    ctx: &Ctx<'_>,
    header: &EntryHeader,
    change: &RecordChange,
    marker: &FileMarker,
    path: &Path,
) -> Result<Option<&'static str>, String> {
    const MISMATCH: &str = "a chunked transfer manifest does not match its entry";
    let named = crate::log_sync::database_attachment_relay_url(ctx.host, &ctx.database_id)
        .is_some_and(|url| crate::log_sync::relay::RelayClient::named_files_at(&url));
    if !named {
        return Ok(None);
    }
    let sealed = std::fs::read(path)
        .map_err(|error| format!("cannot read a fetched chunk manifest: {error}"))?;
    let bytes = sealed.len() as u64;
    if change.manifest_bytes != Some(bytes)
        || !(disk_format::versions::ENVELOPE_OVERHEAD..=index::MAX_BYTES).contains(&bytes)
    {
        return Ok(Some(MISMATCH));
    }
    let Some(plain) = ctx.sealer.open(header, &sealed) else {
        return Ok(Some(MISMATCH));
    };
    let plain = Zeroizing::new(plain);
    let Ok(manifest) = serde_json::from_slice::<Manifest>(&plain) else {
        return Ok(Some(MISMATCH));
    };
    let consistent = change.transfer_blobs.as_ref().is_some_and(|digests| {
        digests.len() == manifest.chunks.len()
            && digests
                .iter()
                .zip(&manifest.chunks)
                .all(|(digest, chunk)| *digest == chunk.sealed_blob_id)
    });
    if manifest.v != 1
        || manifest.size_bytes != marker.size_bytes
        || manifest.blob_id != marker.sha256
        || !consistent
    {
        return Ok(Some(MISMATCH));
    }
    let stamp = super::super::apply::stamp_of(header);
    let source = Source {
        blob_id: index::digest(&sealed),
        bytes,
        file_name: Some(super::super::attachment_name::for_change(
            &ctx.sealer,
            header,
            change,
        )?),
        position: Some(Position {
            signer: stamp.signer,
            stream: stamp.stream,
            seq: stamp.seq,
        }),
    };
    super::super::attachment_cache::keep_position(
        &ctx.host.home,
        &ctx.database_id,
        ctx.sealer.content_key(),
        &marker.sha256,
        &source,
    )?;
    Ok(None)
}

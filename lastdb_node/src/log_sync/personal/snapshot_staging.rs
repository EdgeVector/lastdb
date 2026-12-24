//! Client Step 1: mark retire candidates before snapshot append, and keep
//! sweep from ordinary-dropping digests whose usage was already settled at swap.
//!
//! Gated by `LASTDB_SNAPSHOT_STAGING` (default off). Fail-safe against a server
//! with `SNAPSHOT_STAGING=false`:
//! - `400 upload.purpose` → stop sending the purpose header for this process and
//!   continue on today's counted upload path.
//! - `404 http.route` on mark-retire → skip marks; append still publishes.
//! - `409 snapshot.staging` → fail this attempt without retry loops; prior snapshot intact.
//! - `429 quota.bytes` at upload or swap → clear error; prior snapshot and local state intact.
//!
//! Purpose is unsigned today (server contract). Sweep still calls `blob/list` so
//! the relay can drain retire-marked rows after grace without a second usage release.

use std::collections::BTreeSet;
use std::path::Path;

use relay_protocol::snapshot_staging::{
    MarkRetire, Request as StagingRequest, Staging, MARK_BATCH,
};
use relay_protocol::{ErrorCode, StreamPosition, MAX_DROP_HEADS};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::snapshot_manifest::Manifest;
use super::snapshot_state;
use super::Ctx;
use crate::log_sync::blob_transfer::{
    is_mark_route_missing, is_quota_bytes, is_staging_conflict, staging_enabled, HeadAt, DROP_BATCH,
};
use crate::log_sync::relay::{CallError, RelayClient, StreamHead as RelayStream};
use crate::profile::private_fs as disk;

/// Sidecar beside `snapshot-last.json` (not a store file).
const RETIRED_FILE: &str = "snapshot-staging-retired.json";
const ACCOUNT_FULL: &str = "account storage is full: the new snapshot's live total still exceeds the quota; the previous snapshot is unchanged";
const STAGING_BUSY: &str = "snapshot staging is busy on the relay (another stage is open or still draining); the previous snapshot is unchanged";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetiredFile {
    /// Snapshot seq that was current when these digests were marked (the one replaced).
    prior_seq: u64,
    digests: Vec<String>,
}

/// Digests from the prior published cut that the new cut no longer names.
pub(super) fn obsolete_from_prior(
    prior: &Manifest,
    next: &Manifest,
) -> Result<Vec<String>, String> {
    let next_manifest = next.upload_bytes()?;
    let next_id = app_identity_crypto::hex_lower(&Sha256::digest(&next_manifest));
    let mut keep = BTreeSet::from([next_id]);
    keep.extend(next.files.iter().map(|file| file.blob_id.clone()));
    let prior_raw = prior.upload_bytes()?;
    let prior_id = app_identity_crypto::hex_lower(&Sha256::digest(&prior_raw));
    let mut obsolete = Vec::new();
    if !keep.contains(&prior_id) {
        obsolete.push(prior_id);
    }
    for file in &prior.files {
        if !keep.contains(&file.blob_id) {
            obsolete.push(file.blob_id.clone());
        }
    }
    obsolete.sort();
    obsolete.dedup();
    Ok(obsolete)
}

/// Mark obsolete recovery digests in batches of at most 25 before the signed Snapshot append.
pub(super) async fn mark_before_append(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    prior_seq: u64,
    next: &Manifest,
) -> Result<(), String> {
    if !staging_enabled() || prior_seq == 0 || !client.uses_hosted_log_put() {
        return Ok(());
    }
    let Some(last) = snapshot_state::load_last(&ctx.host.home, &ctx.database_id)?
        .filter(|last| last.report.seq == prior_seq)
    else {
        return Ok(());
    };
    let digests = obsolete_from_prior(&last.manifest, next)?;
    if digests.is_empty() {
        return Ok(());
    }
    let book = super::cited::grant_book(&ctx.store).await?;
    let fence_members =
        book.state().has_writer() || (client.uses_hosted_log_put() && !book.proposers().is_empty());
    let heads = other_heads(ctx, streams, fence_members);
    if heads.len() > MAX_DROP_HEADS {
        return Err(format!(
            "the relay lists more than {MAX_DROP_HEADS} streams; cannot fence snapshot staging"
        ));
    }
    let snapshot = StreamPosition {
        signer: None,
        stream: ctx.snapshot_device_hex.clone(),
        seq: prior_seq,
    };
    let mut marked = Vec::new();
    for chunk in digests.chunks(MARK_BATCH.min(DROP_BATCH)) {
        match mark_batch(client, &ctx.database_id, &snapshot, &heads, chunk).await {
            Ok(batch) => marked.extend(batch),
            Err(MarkError::RouteMissing) => return Ok(()),
            Err(MarkError::Busy) => return Err(STAGING_BUSY.into()),
            Err(MarkError::Quota) => return Err(ACCOUNT_FULL.into()),
            Err(MarkError::Other(message)) => return Err(message),
        }
    }
    remember_retired(ctx, prior_seq, &marked)?;
    Ok(())
}

enum MarkError {
    RouteMissing,
    Busy,
    Quota,
    Other(String),
}

async fn mark_batch(
    client: &RelayClient,
    database_id: &str,
    snapshot: &StreamPosition,
    heads: &[HeadAt],
    blob_id: &[String],
) -> Result<Vec<String>, MarkError> {
    if blob_id.is_empty() {
        return Ok(Vec::new());
    }
    let request = StagingRequest::mark_retire(
        database_id.to_owned(),
        MarkRetire {
            snapshot: snapshot.clone(),
            heads: heads.to_vec(),
            blob_id: blob_id.to_vec(),
        },
    );
    match client.call_tracked::<Staging>(&request).await {
        Ok((_answer, _)) => Ok(blob_id.to_vec()),
        Err(error) if is_mark_route_missing(&error) => Err(MarkError::RouteMissing),
        Err(error) if is_staging_conflict(&error) => Err(MarkError::Busy),
        Err(error) if is_quota_bytes(&error) => Err(MarkError::Quota),
        Err(error) if heads_moved(&error) => Err(MarkError::Other(
            "stream heads moved while marking snapshot retire candidates; retry the snapshot"
                .into(),
        )),
        Err(error) => Err(MarkError::Other(error.message)),
    }
}

fn heads_moved(error: &CallError) -> bool {
    error
        .refusal(409)
        .is_some_and(|answer| answer.code == ErrorCode::Heads)
}

fn other_heads(ctx: &Ctx<'_>, streams: &[RelayStream], fence_members: bool) -> Vec<HeadAt> {
    streams
        .iter()
        .filter(|stream| {
            (fence_members || stream.writer == ctx.owner_hex)
                && !stream.is(&ctx.owner_hex, &ctx.snapshot_device_hex)
        })
        .map(|stream| HeadAt {
            signer: (stream.writer != ctx.owner_hex).then(|| stream.writer.clone()),
            stream: stream.stream.clone(),
            seq: stream.head_seq,
        })
        .collect()
}

fn remember_retired(ctx: &Ctx<'_>, prior_seq: u64, digests: &[String]) -> Result<(), String> {
    if digests.is_empty() {
        return Ok(());
    }
    let mut known = load_retired(&ctx.host.home, &ctx.database_id)?.unwrap_or(RetiredFile {
        prior_seq,
        digests: Vec::new(),
    });
    if known.prior_seq != prior_seq {
        known = RetiredFile {
            prior_seq,
            digests: Vec::new(),
        };
    }
    known.digests.extend(digests.iter().cloned());
    known.digests.sort();
    known.digests.dedup();
    let bytes = serde_json::to_vec(&known).map_err(|_| "cannot encode staging retire list")?;
    disk::write_private(
        &snapshot_state::file_of(&ctx.host.home, &ctx.database_id, RETIRED_FILE),
        &bytes,
    )
    .map_err(|_| "cannot save staging retire list".into())
}

fn load_retired(home: &Path, database_id: &str) -> Result<Option<RetiredFile>, String> {
    let path = snapshot_state::file_of(home, database_id, RETIRED_FILE);
    let Some(bytes) =
        disk::read_limited(&path, 256 * 1024).map_err(|_| "cannot read staging retire list")?
    else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes).map_err(|_| "unreadable staging retire list".into())
}

/// Digests whose usage was settled at the staging swap; ordinary `blob/drop` must not release again.
pub(super) fn exclude_from_sweep(home: &Path, database_id: &str, digests: &mut Vec<String>) {
    let Ok(Some(retired)) = load_retired(home, database_id) else {
        return;
    };
    let skip: BTreeSet<_> = retired.digests.into_iter().collect();
    digests.retain(|digest| !skip.contains(digest));
}

/// Drop local retire tracking once the relay no longer lists those digests (post-grace drain).
pub(super) fn clear_if_drained(
    home: &Path,
    database_id: &str,
    listed: &std::collections::BTreeMap<String, u64>,
) {
    let Ok(Some(retired)) = load_retired(home, database_id) else {
        return;
    };
    if retired
        .digests
        .iter()
        .any(|digest| listed.contains_key(digest))
    {
        return;
    }
    let _ = disk::remove_private(&snapshot_state::file_of(home, database_id, RETIRED_FILE));
}

/// Map a relay append refusal into a snapshot error that leaves the prior cut intact.
pub(super) fn append_refusal(error: &str) -> Option<&'static str> {
    if error.contains("HTTP 429") && error.contains("quota.bytes") {
        Some(ACCOUNT_FULL)
    } else if error.contains("HTTP 409") && error.contains("snapshot.staging") {
        Some(STAGING_BUSY)
    } else {
        None
    }
}

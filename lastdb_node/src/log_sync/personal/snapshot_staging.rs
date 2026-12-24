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

use mutation_log::SnapshotThrough;
use relay_protocol::snapshot_staging::{
    MarkRetire, MarkRetireAnswer, Request as StagingRequest, Staging, MARK_BATCH,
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
/// Compact JSON of 4,097 hex digests is about 275 KiB; keep a margin above that.
const RETIRED_LIMIT: usize = 512 * 1024;
const ACCOUNT_FULL: &str = "account storage is full: the new snapshot's live total still exceeds the quota; the previous snapshot is unchanged";
const STAGING_BUSY: &str = "snapshot staging is busy on the relay (another stage is open or still draining); the previous snapshot is unchanged";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetiredFile {
    /// Snapshot seq that was current when these digests were marked (the one replaced).
    prior_seq: u64,
    digests: Vec<String>,
}

struct PendingMarks {
    prior_seq: u64,
    confirmed: Vec<String>,
    skipped: Vec<String>,
}

/// File digests from the prior published cut that the new cut no longer names.
///
/// The fenced snapshot's manifest blob is never marked: both the cloud relay
/// and `reference_relay` refuse that digest on `mark_retire`. Ordinary sweep
/// drops the replaced manifest after the new snapshot is live.
pub(super) fn obsolete_from_prior(
    prior: &Manifest,
    next: &Manifest,
) -> Result<Vec<String>, String> {
    let next_manifest = next.upload_bytes()?;
    let next_id = app_identity_crypto::hex_lower(&Sha256::digest(&next_manifest));
    let mut keep = BTreeSet::from([next_id]);
    keep.extend(next.files.iter().map(|file| file.blob_id.clone()));
    let mut obsolete = Vec::new();
    for file in &prior.files {
        if !keep.contains(&file.blob_id) {
            obsolete.push(file.blob_id.clone());
        }
    }
    obsolete.sort();
    obsolete.dedup();
    Ok(obsolete)
}

/// Mark obsolete recovery objects, append the signed Snapshot, then persist only
/// confirmed retirements. The sidecar is written after append succeeds.
pub(super) async fn append_after_marks(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    opts: &super::snapshot_upload::UploadOpts<'_>,
    next: &Manifest,
    manifest: (&str, u64),
    through: &[SnapshotThrough],
) -> Result<mutation_log::StreamHead, String> {
    let pending =
        mark_before_append(ctx, client, opts.streams, opts.existing_snap_seq, next).await?;
    let head = super::snapshot_entry::append_snapshot(
        ctx,
        client,
        opts.first,
        manifest,
        opts.existing_snap_seq,
        through,
    )
    .await?;
    commit_retired(ctx, client, pending).await?;
    Ok(head)
}

/// Mark obsolete recovery digests in batches of at most 25 before the signed Snapshot append.
async fn mark_before_append(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    prior_seq: u64,
    next: &Manifest,
) -> Result<PendingMarks, String> {
    let empty = PendingMarks {
        prior_seq,
        confirmed: Vec::new(),
        skipped: Vec::new(),
    };
    if !staging_enabled() || prior_seq == 0 || !client.uses_hosted_log_put() {
        return Ok(empty);
    }
    let Some(last) = snapshot_state::load_last(&ctx.host.home, &ctx.database_id)?
        .filter(|last| last.report.seq == prior_seq)
    else {
        return Ok(empty);
    };
    let digests = obsolete_from_prior(&last.manifest, next)?;
    if digests.is_empty() {
        return Ok(empty);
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
    let mut confirmed = Vec::new();
    let mut skipped = Vec::new();
    for chunk in digests.chunks(MARK_BATCH.min(DROP_BATCH)) {
        match mark_chunk(client, &ctx.database_id, &snapshot, &heads, chunk).await {
            Ok((marked, skipped_chunk)) => {
                confirmed.extend(marked);
                skipped.extend(skipped_chunk);
            }
            Err(MarkError::RouteMissing) => return Ok(empty),
            Err(MarkError::Busy) => return Err(STAGING_BUSY.into()),
            Err(MarkError::Quota) => return Err(ACCOUNT_FULL.into()),
            Err(MarkError::Other(message)) => return Err(message),
        }
    }
    Ok(PendingMarks {
        prior_seq,
        confirmed,
        skipped,
    })
}

enum MarkError {
    RouteMissing,
    Busy,
    Quota,
    Other(String),
}

async fn mark_chunk(
    client: &RelayClient,
    database_id: &str,
    snapshot: &StreamPosition,
    heads: &[HeadAt],
    blob_id: &[String],
) -> Result<(Vec<String>, Vec<String>), MarkError> {
    let answer = mark_batch(client, database_id, snapshot, heads, blob_id).await?;
    if answer.skipped == 0 && answer.marked as usize == blob_id.len() {
        return Ok((blob_id.to_vec(), Vec::new()));
    }
    let mut confirmed = Vec::new();
    let mut skipped = Vec::new();
    for digest in blob_id {
        let one = mark_batch(
            client,
            database_id,
            snapshot,
            heads,
            std::slice::from_ref(digest),
        )
        .await?;
        if one.marked == 1 {
            confirmed.push(digest.clone());
        } else {
            skipped.push(digest.clone());
        }
    }
    Ok((confirmed, skipped))
}

async fn mark_batch(
    client: &RelayClient,
    database_id: &str,
    snapshot: &StreamPosition,
    heads: &[HeadAt],
    blob_id: &[String],
) -> Result<MarkRetireAnswer, MarkError> {
    if blob_id.is_empty() {
        return Ok(MarkRetireAnswer::default());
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
        Ok((answer, _)) => Ok(answer),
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

async fn commit_retired(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    pending: PendingMarks,
) -> Result<(), String> {
    let mut confirmed = pending.confirmed;
    if !pending.skipped.is_empty() {
        // Already-marked retries are skipped by the relay and still listed until drain.
        if let Ok(listed) = client.blob_list(&ctx.database_id).await {
            for digest in pending.skipped {
                if listed.contains_key(&digest) {
                    confirmed.push(digest);
                }
            }
        }
    }
    remember_retired(ctx, pending.prior_seq, &confirmed)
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
    if bytes.len() > RETIRED_LIMIT {
        return Err("staging retire list exceeds the local bound".into());
    }
    disk::write_private(
        &snapshot_state::file_of(&ctx.host.home, &ctx.database_id, RETIRED_FILE),
        &bytes,
    )
    .map_err(|_| "cannot save staging retire list".into())
}

fn load_retired(home: &Path, database_id: &str) -> Result<Option<RetiredFile>, String> {
    let path = snapshot_state::file_of(home, database_id, RETIRED_FILE);
    let Some(bytes) =
        disk::read_limited(&path, RETIRED_LIMIT).map_err(|_| "cannot read staging retire list")?
    else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes).map_err(|_| "unreadable staging retire list".into())
}

/// Digests whose usage was settled at the staging swap; ordinary `blob/drop` must not release again.
pub(super) fn exclude_from_sweep(
    home: &Path,
    database_id: &str,
    digests: &mut Vec<String>,
) -> Result<(), String> {
    let Some(retired) = load_retired(home, database_id)? else {
        return Ok(());
    };
    let skip: BTreeSet<_> = retired.digests.into_iter().collect();
    digests.retain(|digest| !skip.contains(digest));
    Ok(())
}

/// Drop local retire tracking once the relay no longer lists those digests (post-grace drain).
pub(super) fn clear_if_drained(
    home: &Path,
    database_id: &str,
    listed: &std::collections::BTreeMap<String, u64>,
) -> Result<(), String> {
    let Some(retired) = load_retired(home, database_id)? else {
        return Ok(());
    };
    if retired
        .digests
        .iter()
        .any(|digest| listed.contains_key(digest))
    {
        return Ok(());
    }
    disk::remove_private(&snapshot_state::file_of(home, database_id, RETIRED_FILE))
        .map_err(|_| "cannot clear staging retire list".into())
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

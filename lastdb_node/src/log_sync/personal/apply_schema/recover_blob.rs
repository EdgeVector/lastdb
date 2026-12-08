//! Attachment blob fetching and snapshot carrier verification for [`super::recover_select`].

use std::path::PathBuf;

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::schema::types::{FileWrite, Mutation, MutationType};
use relay_protocol::{ErrorAnswer, ErrorCode};

use super::super::body::RecordFile;
use super::super::{files, Ctx};
use super::recover::Candidate;
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

pub(super) enum CandidateBlob {
    Ready(Option<PathBuf>, bool),
    ReclaimedBySnapshot,
    InvalidMember,
}

pub(super) struct MaterializedStream {
    pub(super) entries: Vec<(ReplayStamp, Mutation)>,
    pub(super) reclaimed_file_stamp: Option<ReplayStamp>,
}

impl MaterializedStream {
    pub(super) const fn empty() -> Self {
        Self {
            entries: Vec::new(),
            reclaimed_file_stamp: None,
        }
    }
}

pub(super) fn is_delete(mutation: &Mutation) -> bool {
    matches!(
        mutation.mutation_type,
        MutationType::Delete | MutationType::Purge
    )
}

/// True when `snap` provides a verified post-delete attachment carrier for a stream
/// candidate whose blob was reclaimed after snapshot compaction (`req_stamp`).
pub(super) fn snap_carries_reclaimed_file(
    snap: &[(ReplayStamp, Mutation)],
    stream: &[(ReplayStamp, Mutation)],
    req_stamp: &ReplayStamp,
) -> bool {
    let max_del = snap
        .iter()
        .chain(stream.iter())
        .filter(|(_, m)| is_delete(m))
        .map(|(s, _)| s)
        .max();
    snap.iter().any(|(s, m)| {
        max_del.is_none_or(|del| s > del)
            && ((s == req_stamp && matches!(m.file_write, Some(FileWrite::Put(_))))
                || (s > req_stamp && !m.replay_subslots_only && m.file_write.is_some()))
    })
}

fn snap_mentions_stamp(snap: &[(ReplayStamp, Mutation)], stamp: &ReplayStamp) -> bool {
    snap.iter().any(|(s, _)| s == stamp)
}

pub(super) async fn fetch_candidate_blob(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    stamp: &ReplayStamp,
    cand: &Candidate,
    snap: &[(ReplayStamp, Mutation)],
) -> Result<CandidateBlob, String> {
    let RecordFile::Put(marker) = &cand.record.file else {
        return Ok(CandidateBlob::Ready(None, false));
    };
    if let Some(spooled) = &cand.spooled_file {
        return Ok(CandidateBlob::Ready(Some(spooled.clone()), false));
    }
    let Some(sha256) = cand.file_sha256.as_deref() else {
        if cand.header.node_key != ctx.owner_key() {
            return Ok(CandidateBlob::InvalidMember);
        }
        return Err("a record sets a file that its entry does not name".into());
    };
    let dest = ctx
        .host
        .home
        .join(disk_format::layout::LOG_SYNC_DIR)
        .join(&ctx.database_id)
        .join(disk_format::layout::LOG_SYNC_INCOMING_DIR)
        .join(format!("recover-{sha256}"));
    if let Err(error) = client
        .blob_get(
            &ctx.database_id,
            sha256,
            marker.size_bytes + files::ENVELOPE_OVERHEAD,
            &dest,
        )
        .await
    {
        let _ = disk::remove_private(&dest);
        if cand.snapshot_covered && is_not_found_blob_error(&error) {
            if cand.header.node_key != ctx.owner_key() && !snap_mentions_stamp(snap, stamp) {
                tracing::warn!(
                    target: "lastdbd::log_sync",
                    %error,
                    "skipping unverified member attachment candidate absent from snapshot"
                );
                return Ok(CandidateBlob::InvalidMember);
            }
            return Ok(CandidateBlob::ReclaimedBySnapshot);
        }
        if cand.header.node_key != ctx.owner_key() && is_permanent_member_blob_error(&error) {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %error,
                "skipping invalid member attachment candidate during schema recovery"
            );
            return Ok(CandidateBlob::InvalidMember);
        }
        return Err(error);
    }
    Ok(CandidateBlob::Ready(Some(dest), true))
}

fn is_permanent_member_blob_error(error: &str) -> bool {
    error.starts_with("blob.get size differs from its entry") || is_not_found_blob_error(error)
}

fn is_not_found_blob_error(error: &str) -> bool {
    if !error.contains("HTTP 404") {
        return false;
    }
    error
        .find('{')
        .and_then(|at| serde_json::from_str::<ErrorAnswer>(&error[at..]).ok())
        .is_some_and(|body| body.code == ErrorCode::NotFound)
}

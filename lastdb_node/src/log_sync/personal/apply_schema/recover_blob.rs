//! Attachment blob fetching and snapshot carrier verification for [`super::recover_select`].

use std::collections::BTreeMap;
use std::path::PathBuf;

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::record_value::FileMarker;
use fold_db::schema::types::{FileWrite, Mutation, MutationType};
use relay_protocol::{ErrorAnswer, ErrorCode};

use super::super::body::RecordFile;
use super::super::{attachment_links, files, Ctx};
use super::recover::Candidate;
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

pub(super) fn verified_marker(
    file: &RecordFile,
    has_blob: bool,
    owner: bool,
) -> Result<Option<&FileMarker>, &'static str> {
    let marker = match file {
        RecordFile::Put(marker) if has_blob && !marker.missing => marker,
        RecordFile::Missing(marker) if owner && !has_blob && marker.missing => marker,
        RecordFile::Keep | RecordFile::Clear if !has_blob => return Ok(None),
        _ => return Err("invalid recovery file reference"),
    };
    if !marker.has_valid_hash() || marker.size_bytes > fold_db::storage::MAX_RECORD_FILE_BYTES {
        return Err("invalid recovery file marker");
    }
    Ok(Some(marker))
}

/// An owner notice annotates only an exact earlier file. Never select the
/// notice itself as a fields, creator or attachment winner during recovery.
#[derive(Default)]
pub(super) struct Notices {
    records: BTreeMap<String, Vec<(Option<ReplayStamp>, FileMarker)>>,
}

impl Notices {
    pub(super) fn extract(entries: &mut BTreeMap<ReplayStamp, Candidate>) -> Self {
        let mut notices = Self::default();
        entries.retain(|_, candidate| {
            let RecordFile::Missing(marker) = &candidate.record.file else {
                return true;
            };
            notices
                .records
                .entry(candidate.digest.clone())
                .or_default()
                .push((candidate.record.mutation.missing_at.take(), marker.clone()));
            false
        });
        if !notices.records.is_empty() {
            for (stamp, candidate) in entries {
                if let RecordFile::Put(marker) = &candidate.record.file {
                    if let Some(missing) = notices.annotation(&candidate.digest, stamp, marker) {
                        candidate.record.file = RecordFile::Missing(missing.clone());
                    }
                }
            }
        }
        notices
    }

    fn annotation(
        &self,
        digest: &str,
        stamp: &ReplayStamp,
        marker: &FileMarker,
    ) -> Option<&FileMarker> {
        let entries = self.records.get(digest)?;
        let mut missing = marker.clone();
        missing.missing = true;
        entries.iter().find_map(|(target, expected)| {
            let same = match target {
                None => stamp.seq == 0,
                Some(at) => {
                    at.signer == stamp.signer && at.stream == stamp.stream && at.seq == stamp.seq
                }
            };
            (same && expected == &missing).then_some(expected)
        })
    }

    pub(super) fn annotate_snapshot(
        &self,
        records: &mut super::recover::RecoveredRecords,
        selected: &mut Vec<(String, FileMarker, ReplayStamp)>,
    ) {
        if self.records.is_empty() {
            return;
        }
        for (digest, versions) in records {
            for (stamp, mutation) in versions {
                if let Some(marker) = &mutation.file {
                    if let Some(missing) = self.annotation(digest, stamp, marker) {
                        mutation.file = Some(missing.clone());
                        mutation.file_write = Some(FileWrite::Missing);
                    }
                }
            }
        }
        // Native file keys end in record digest, writer-local stream and counter.
        selected.retain(|(path, marker, stamp)| {
            path.rsplit(':')
                .nth(2)
                .is_none_or(|digest| self.annotation(digest, stamp, marker).is_none())
        });
    }
}

pub(super) enum CandidateBlob {
    Ready(Option<PathBuf>, bool),
    SweepedBySnapshot,
    InvalidMember,
}

pub(super) struct MaterializedStream {
    pub(super) entries: Vec<(ReplayStamp, Mutation)>,
    pub(super) swept_file_stamp: Option<ReplayStamp>,
}

impl MaterializedStream {
    pub(super) const fn empty() -> Self {
        Self {
            entries: Vec::new(),
            swept_file_stamp: None,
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
/// candidate whose blob was swept after snapshot compaction (`req_stamp`).
pub(super) fn snap_carries_swept_file(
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
            && ((s == req_stamp
                && matches!(
                    m.file_write,
                    Some(FileWrite::Put(_) | FileWrite::Deferred(_) | FileWrite::Missing)
                ))
                || (s > req_stamp && m.file_write.is_some()))
    })
}

fn snap_mentions_stamp(snap: &[(ReplayStamp, Mutation)], stamp: &ReplayStamp) -> bool {
    snap.iter().any(|(s, _)| s == stamp)
}

pub(super) async fn fetch_candidate_blob(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    (stamp, cand): &mut (ReplayStamp, Candidate),
    snap: &[(ReplayStamp, Mutation)],
) -> Result<CandidateBlob, String> {
    let RecordFile::Put(marker) = &cand.record.file else {
        return Ok(CandidateBlob::Ready(None, false));
    };
    if let Some(spooled) = &cand.spooled_file {
        return Ok(CandidateBlob::Ready(Some(spooled.clone()), false));
    }
    let Some(sha256) = cand.file_sha256.as_deref() else {
        if cand.header.signer != ctx.owner_key() {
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
    let bytes = marker.size_bytes + files::ENVELOPE_OVERHEAD;
    let named = client.uses_named_files();
    let result = if named {
        client
            .check_attachment(&ctx.database_id, sha256, bytes)
            .await
    } else {
        client
            .blob_get(&ctx.database_id, sha256, bytes, &dest)
            .await
    };
    if let Err(error) = result {
        if !named {
            let _ = disk::remove_private(&dest);
        }
        if cand.snapshot_covered && is_not_found_blob_error(&error) {
            if cand.header.signer != ctx.owner_key() && !snap_mentions_stamp(snap, stamp) {
                tracing::warn!(
                    target: "lastdbd::log_sync",
                    %error,
                    "skipping unverified member attachment candidate absent from snapshot"
                );
                return Ok(CandidateBlob::InvalidMember);
            }
            return Ok(CandidateBlob::SweepedBySnapshot);
        }
        if cand.header.signer != ctx.owner_key() && is_permanent_member_blob_error(&error) {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %error,
                "skipping invalid member attachment candidate during schema recovery"
            );
            return Ok(CandidateBlob::InvalidMember);
        }
        return Err(error);
    }
    if named {
        attachment_links::defer(
            ctx,
            &cand.header,
            &mut cand.record,
            sha256.to_owned(),
            bytes,
        )
        .await?;
        return Ok(CandidateBlob::Ready(None, false));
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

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
    if !marker.has_valid_hash()
        || marker.size_bytes > disk_format::versions::MAX_CHUNKED_RECORD_FILE_BYTES
    {
        return Err("invalid recovery file marker");
    }
    Ok(Some(marker))
}

/// Owner-signed availability entries can replace a payload, but never a
/// record or the order of its original file edit. Repairs address the original
/// file edit and missing notices address one particular upload.
#[derive(Default)]
pub(super) struct Notices {
    records: BTreeMap<String, Updates>,
}

type Position = Option<(String, String, u64)>;
type Updates = BTreeMap<Position, Vec<(ReplayStamp, Candidate)>>;

fn preferred<'a>(
    updates: &'a Updates,
    target: &Position,
    marker: &FileMarker,
    missing: bool,
) -> Option<&'a (ReplayStamp, Candidate)> {
    let mut wanted = marker.clone();
    wanted.missing = missing;
    // Candidates came from a BTreeMap in signed order.
    updates
        .get(target)?
        .iter()
        .rev()
        .find(|(_, change)| match &change.record.file {
            RecordFile::Put(file) | RecordFile::Missing(file) => *file == wanted,
            _ => false,
        })
}

fn position(stamp: &ReplayStamp) -> Position {
    (stamp.seq != 0).then(|| (stamp.signer.clone(), stamp.stream.clone(), stamp.seq))
}

impl Notices {
    pub(super) fn extract(entries: &mut BTreeMap<ReplayStamp, Candidate>) -> Result<Self, String> {
        let mut notices = Self::default();
        let mut originals = Vec::new();
        for (stamp, candidate) in std::mem::take(entries) {
            let mutation = &candidate.record.mutation;
            if mutation.missing_notice {
                let target = mutation.missing_at.as_ref().and_then(position);
                notices
                    .records
                    .entry(candidate.digest.clone())
                    .or_default()
                    .entry(target)
                    .or_default()
                    .push((stamp, candidate));
            } else {
                originals.push((stamp, candidate));
            }
        }
        for (mut stamp, mut candidate) in originals {
            if let RecordFile::Put(marker) = &candidate.record.file {
                if let Some(change) = notices.annotation(&candidate.digest, &mut stamp, marker)? {
                    candidate.record.file = change.record.file.clone();
                    if matches!(change.record.file, RecordFile::Put(_)) {
                        // The original fields, inline slot and creator stay at
                        // their original stamp. Only file opening uses this header.
                        candidate.header = change.header.clone();
                        candidate.file_sha256.clone_from(&change.file_sha256);
                        candidate.spooled_file.clone_from(&change.spooled_file);
                        candidate.snapshot_covered = change.snapshot_covered;
                    }
                }
            }
            entries.insert(stamp, candidate);
        }
        Ok(notices)
    }

    fn annotation(
        &self,
        digest: &str,
        stamp: &mut ReplayStamp,
        marker: &FileMarker,
    ) -> Result<Option<&Candidate>, String> {
        let Some(entries) = self.records.get(digest) else {
            return Ok(None);
        };
        let mut found = None;
        let original = stamp.repair_target()?;
        let target = original.as_ref().and_then(position);
        if let Some((at, change)) = preferred(entries, &target, marker, false) {
            if !stamp.has_repair_source() || at > &stamp.file_source()? {
                *stamp = stamp.with_repair_source(at, original.as_ref())?;
                found = Some(change);
            }
        }
        let active = position(&stamp.file_source()?);
        Ok(preferred(entries, &active, marker, true)
            .map(|(_, change)| change)
            .or(found))
    }

    pub(super) async fn annotate_snapshot(
        &self,
        ctx: &Ctx<'_>,
        client: &RelayClient,
        records: &mut super::recover::RecoveredRecords,
        selected: &mut Vec<(String, FileMarker, ReplayStamp)>,
    ) -> Result<(), String> {
        if self.records.is_empty() {
            return Ok(());
        }
        let mut replaced = std::collections::BTreeSet::new();
        for (digest, versions) in records {
            for (stamp, mutation) in versions {
                let Some(marker) = &mutation.file else {
                    continue;
                };
                let Some(change) = self.annotation(digest, stamp, marker)? else {
                    continue;
                };
                match &change.record.file {
                    RecordFile::Missing(missing) => {
                        mutation.file = Some(missing.clone());
                        mutation.file_write = Some(FileWrite::Missing);
                    }
                    RecordFile::Put(_) => {
                        let mut repair = (stamp.file_source()?, change.clone());
                        let CandidateBlob::Ready(path, remove) =
                            fetch_candidate_blob(ctx, client, &mut repair, &[]).await?
                        else {
                            return Err("a recovered repair has no matching upload".into());
                        };
                        let ready = super::super::apply::prepare(
                            ctx,
                            &mut repair.1.record,
                            &repair.1.header,
                            path.as_deref(),
                        );
                        if remove {
                            if let Some(path) = &path {
                                let _ = disk::remove_private(path);
                            }
                        }
                        if ready?.is_some() {
                            return Err("invalid repair in schema recovery".into());
                        }
                        mutation.file = repair.1.record.mutation.file;
                        mutation.file_write = repair.1.record.mutation.file_write;
                    }
                    _ => continue,
                }
                replaced.insert((digest.clone(), stamp.clone()));
            }
        }
        // Only the replaced carrier is obsolete. Keep every other signed
        // snapshot reference and verify it in the ordinary recovery path.
        selected.retain(|(path, _, stamp)| {
            path.rsplit(':')
                .nth(2)
                .is_none_or(|digest| !replaced.contains(&(digest.to_owned(), stamp.clone())))
        });
        Ok(())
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
                    Some(
                        FileWrite::Put(_)
                            | FileWrite::Chunks(_)
                            | FileWrite::Deferred(_)
                            | FileWrite::Missing,
                    )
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

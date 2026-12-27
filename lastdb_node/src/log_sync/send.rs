//! Send a batch of the database's signed entries and files to the relay.

use std::collections::HashSet;
use std::path::Path;

use mutation_log::{SignedEntry, StreamKind};
use relay_protocol::{error_fields, ErrorCode};

use super::relay::{CallError, RelayClient};

/// Entries that need the relay's individual admission checks travel inline. A sender
/// with a contiguous run of sealed entries can put it in one segment after the known head.
pub(super) enum Transport {
    Inline,
    SegmentAfter(u64),
}

/// The signed digest and the actual file to stream. A linked attachment
/// takes its private remote name from the signed write, never its spool path.
///
/// Chunk envelopes set `parent_digest` to the transfer-manifest digest named
/// by `body.file`, so partition/segment upload keeps them with that entry.
#[derive(Clone, Copy)]
pub(super) struct UploadFile<'a> {
    pub(super) blob_id: &'a str,
    pub(super) path: &'a Path,
    pub(super) name: Option<&'a str>,
    pub(super) parent_digest: Option<&'a str>,
}

/// Return the file names actually confirmed in this turn. A retry after
/// log trimming can acknowledge old entries without uploading their files.
pub(super) async fn send_batch(
    client: &RelayClient,
    database_id: &str,
    entries: &[SignedEntry],
    files: &[UploadFile<'_>],
    transport: Transport,
) -> Result<HashSet<String>, String> {
    let known_head = match transport {
        Transport::Inline => client.known_own_head(database_id).unwrap_or(0),
        Transport::SegmentAfter(head) => head,
    };
    let (fresh_files, repair_files) =
        partition_files(client, database_id, entries, files, known_head).await?;
    put_files(client, database_id, &fresh_files).await?;
    match transport {
        Transport::Inline => {
            append_inline(client, database_id, entries, &fresh_files, &repair_files).await?;
        }
        Transport::SegmentAfter(head) => {
            let mut left = entries;
            while let Some(first) = left.first() {
                let segment = segment_entry(first, client);
                let n = left
                    .iter()
                    .take_while(|entry| segment_entry(entry, client) == segment)
                    .count();
                let (run, rest) = left.split_at(n);
                if segment.is_some() {
                    let at = run.partition_point(|entry| entry.header().seq <= head);
                    let (held, unsent) = run.split_at(at);
                    if !held.is_empty() {
                        client
                            .segment_entries_held(database_id, &held.iter().collect::<Vec<_>>())?;
                    }
                    if !unsent.is_empty() {
                        send_segments(
                            database_id,
                            client,
                            &unsent.iter().collect::<Vec<_>>(),
                            &fresh_files,
                        )
                        .await?;
                    }
                } else {
                    append_inline(client, database_id, run, &[], &[]).await?;
                }
                left = rest;
            }
        }
    }
    // Sweep may have run between the first upload and the append that names a fresh blob,
    // or a previous turn may have failed after landing an untrimmed entry before repairing its
    // blob. Re-check fresh blobs and untrimmed held blobs, never already-trimmed blobs.
    put_files(client, database_id, &fresh_files).await?;
    put_files(client, database_id, &repair_files).await?;
    Ok(fresh_files
        .iter()
        .chain(&repair_files)
        .filter_map(|file| file.name.map(str::to_owned))
        .collect())
}

/// Controls stay inline. Hosted relays also accept a member's signed proposals
/// in segments, under the same per-entry admission as direct data.
fn segment_entry(entry: &SignedEntry, client: &RelayClient) -> Option<StreamKind> {
    match entry {
        SignedEntry::Data { body, .. }
            if body.stream == StreamKind::Direct || client.uses_hosted_log_put() =>
        {
            Some(body.stream)
        }
        _ => None,
    }
}

type FileSlices<'a> = Vec<UploadFile<'a>>;

/// Partition `files` into blobs named by fresh entries (`seq > known_head`) and blobs
/// named only by held entries (`seq <= known_head`) that have not been dropped by
/// `log.trim`. Already-trimmed blobs are omitted so post-trim retries never leak orphans.
async fn partition_files<'a>(
    client: &RelayClient,
    database_id: &str,
    entries: &[SignedEntry],
    files: &[UploadFile<'a>],
    known_head: u64,
) -> Result<(FileSlices<'a>, FileSlices<'a>), String> {
    if files.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut fresh_digests = HashSet::new();
    let mut held: Vec<(u64, String)> = Vec::new();
    for entry in entries {
        let SignedEntry::Data { header, body, .. } = entry else {
            continue;
        };
        let Some(file) = &body.file else {
            continue;
        };
        let sha = file.to_hex();
        if header.seq > known_head {
            fresh_digests.insert(sha);
        } else {
            held.push((header.seq, sha));
        }
    }
    let fresh = select_files(files, &fresh_digests);
    held.retain(|(_, sha)| !fresh_digests.contains(sha));
    if held.is_empty() {
        return Ok((fresh, Vec::new()));
    }
    let untrimmed_from = first_untrimmed_seq(client, database_id, &held).await?;
    let repair_digests: HashSet<String> = held
        .into_iter()
        .filter(|(seq, _)| untrimmed_from.is_some_and(|first| *seq >= first))
        .map(|(_, sha)| sha)
        .collect();
    Ok((fresh, select_files(files, &repair_digests)))
}

fn select_files<'a>(files: &[UploadFile<'a>], digests: &HashSet<String>) -> FileSlices<'a> {
    if digests.is_empty() {
        return Vec::new();
    }
    files
        .iter()
        .copied()
        .filter(|file| {
            digests.contains(file.blob_id)
                || file
                    .parent_digest
                    .is_some_and(|parent| digests.contains(parent))
        })
        .collect()
}

/// Lowest `seq` among `held` not dropped by `log.trim`, or `None` when all are trimmed.
async fn first_untrimmed_seq(
    client: &RelayClient,
    database_id: &str,
    held: &[(u64, String)],
) -> Result<Option<u64>, String> {
    let mut seqs: Vec<u64> = held.iter().map(|(seq, _)| *seq).collect();
    seqs.sort_unstable();
    seqs.dedup();
    let Some(&last) = seqs.last() else {
        return Ok(None);
    };
    if client.own_entry_trimmed(database_id, last).await? {
        return Ok(None);
    }
    let first = seqs[0];
    if seqs.len() == 1 || !client.own_entry_trimmed(database_id, first).await? {
        return Ok(Some(first));
    }
    // Invariant: `seqs[lo]` is trimmed, `seqs[hi]` is untrimmed, and `lo < hi`.
    let (mut lo, mut hi) = (0usize, seqs.len() - 1);
    while lo + 1 < hi {
        let mid = lo.midpoint(hi);
        if client.own_entry_trimmed(database_id, seqs[mid]).await? {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    Ok(Some(seqs[hi]))
}

/// Append inline entries, retrying once if a concurrent sweep dropped a referenced file blob
/// between upload and append (`404 not_found`, field `entries.file`).
async fn append_inline(
    client: &RelayClient,
    database_id: &str,
    entries: &[SignedEntry],
    fresh_files: &[UploadFile<'_>],
    repair_files: &[UploadFile<'_>],
) -> Result<(), String> {
    let mut tried = 0;
    loop {
        tried += 1;
        match client.append_checked(database_id, entries).await {
            Ok(counts) => return expect_all(counts, entries.len()),
            Err(error) if tried < 2 && is_missing_entry_file(&error) => {
                if fresh_files.is_empty() && repair_files.is_empty() {
                    return Err(error.message);
                }
                put_files(client, database_id, fresh_files).await?;
                put_files(client, database_id, repair_files).await?;
            }
            Err(error) => return Err(error.message),
        }
    }
}

fn is_missing_entry_file(error: &CallError) -> bool {
    error.refusal(404).is_some_and(|answer| {
        answer.code == ErrorCode::NotFound && answer.field == error_fields::ENTRIES_FILE
    })
}

async fn put_files(
    client: &RelayClient,
    database_id: &str,
    files: &[UploadFile<'_>],
) -> Result<(), String> {
    for file in files {
        if let Some(name) = file.name {
            client
                .blob_put_named(database_id, file.blob_id, file.path, name)
                .await?;
        } else {
            client
                .blob_put(database_id, file.blob_id, file.path)
                .await?;
        }
    }
    Ok(())
}

/// Upload sealed attachment objects on the ordinary B2 `blob/put` route without
/// appending to the relay log. Direct-R2 publication uses this before the R2 bundle put.
#[cfg(feature = "direct-r2-dev")]
pub(super) async fn put_attachment_files(
    client: &RelayClient,
    database_id: &str,
    files: &[UploadFile<'_>],
) -> Result<(), String> {
    put_files(client, database_id, files).await
}

/// Keep each hosted segment within the relay's distinct file-check limit.
/// Splitting only at entry boundaries preserves the signed stream order.
async fn send_segments(
    database_id: &str,
    client: &RelayClient,
    entries: &[&SignedEntry],
    files: &[UploadFile<'_>],
) -> Result<(), String> {
    if !client.uses_hosted_log_put() {
        return send_segment(database_id, client, entries, files).await;
    }
    let mut seen_files = HashSet::new();
    let mut start = 0;
    for (index, entry) in entries.iter().enumerate() {
        let file = match entry {
            SignedEntry::Data { body, .. } => body.file.map(|file| file.to_hex()),
            _ => None,
        };
        if file.as_ref().is_some_and(|file| !seen_files.contains(file))
            && seen_files.len() == relay_protocol::MAX_SEGMENT_FILE_REFS
        {
            send_segment(database_id, client, &entries[start..index], files).await?;
            start = index;
            seen_files.clear();
        }
        seen_files.extend(file);
    }
    send_segment(database_id, client, &entries[start..], files).await
}

fn segment_files<'a>(entries: &[&SignedEntry], files: &[UploadFile<'a>]) -> FileSlices<'a> {
    if files.is_empty() {
        return Vec::new();
    }
    let digests: HashSet<String> = entries
        .iter()
        .filter_map(|entry| match entry {
            SignedEntry::Data { body, .. } => body.file.map(|file| file.to_hex()),
            _ => None,
        })
        .collect();
    // Includes chunk envelopes whose parent_digest is a segment entry's body.file.
    select_files(files, &digests)
}

/// Encode `entries` as one segment in memory, put it on the relay, and append the item that names
/// it. A sweep can drop the segment blob or a referenced attachment file between upload and
/// append; the relay then answers 404 (`segment.blob_id` or `entries.file`) and the missing blob
/// goes up once more.
async fn send_segment(
    database_id: &str,
    client: &RelayClient,
    entries: &[&SignedEntry],
    files: &[UploadFile<'_>],
) -> Result<(), String> {
    if entries.is_empty() {
        return Ok(());
    }
    if client.uses_hosted_log_put() {
        relay_protocol::validate_data_segment(database_id, entries.iter().copied(), false)
            .map_err(|field| format!("cannot publish a malformed log segment ({field})"))?;
    }
    let encoded = relay_protocol::encode_segment(entries)?;
    let mut tried = 0;
    loop {
        tried += 1;
        client
            .put_recovery_bytes(database_id, &encoded.append.blob_id, &encoded.bytes)
            .await?;
        match client
            .append_segment(database_id, &encoded.append, entries)
            .await
        {
            Ok(stored) => {
                expect_all(stored, entries.len())?;
                client.note_own_head(database_id, encoded.append.last_seq);
                return Ok(());
            }
            Err(error) if tried < 2 && is_missing_entry_file(&error) => {
                let referenced = segment_files(entries, files);
                if referenced.is_empty() {
                    return Err(error.message);
                }
                put_files(client, database_id, &referenced).await?;
            }
            Err(error) if tried < 2 && error.status == Some(404) => {}
            Err(error) => return Err(error.message),
        }
    }
}

pub(super) fn expect_all((stored, duplicate): (u64, u64), sent: usize) -> Result<(), String> {
    if stored + duplicate == sent as u64 {
        Ok(())
    } else {
        Err(format!(
            "the relay stored {stored} and knew {duplicate} of {sent} entries"
        ))
    }
}

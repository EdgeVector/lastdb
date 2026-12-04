//! Send a batch of the database's signed entries and files to the relay.

use std::collections::HashSet;
use std::path::Path;

use mutation_log::{SignedEntry, StreamKind, SEALED_NAMESPACE};
use relay_protocol::{error_fields, ErrorCode};

use super::relay::{CallError, RelayClient};

/// Entries that need the relay's individual admission checks travel inline. A sender
/// with a contiguous run of sealed entries can put it in one segment after the known head.
pub(super) enum Transport {
    Inline,
    SegmentAfter(u64),
}

pub(super) async fn send_batch(
    client: &RelayClient,
    database_id: &str,
    entries: &[SignedEntry],
    files: &[(&str, &Path)],
    transport: Transport,
) -> Result<(), String> {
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
                let segment = segment_entry(first);
                let n = left
                    .iter()
                    .take_while(|entry| segment_entry(entry) == segment)
                    .count();
                let (run, rest) = left.split_at(n);
                if segment {
                    let at = run.partition_point(|entry| entry.header().writer_seq <= head);
                    let (held, unsent) = run.split_at(at);
                    if !held.is_empty() {
                        client
                            .segment_entries_held(database_id, &held.iter().collect::<Vec<_>>())?;
                    }
                    if !unsent.is_empty() {
                        send_segment(database_id, client, &unsent.iter().collect::<Vec<_>>())
                            .await?;
                    }
                } else {
                    append_inline(client, database_id, run, &[], &[]).await?;
                }
                left = rest;
            }
        }
    }
    // Reclaim may have run between the first upload and the append that names a fresh blob,
    // or a previous turn may have failed after landing an untrimmed entry before repairing its
    // blob. Re-check fresh blobs and untrimmed held blobs, never already-trimmed blobs.
    put_files(client, database_id, &fresh_files).await?;
    put_files(client, database_id, &repair_files).await
}

/// Grants, proposals and decisions with their own entry kind need per-entry admission.
fn segment_entry(entry: &SignedEntry) -> bool {
    matches!(entry, SignedEntry::Data { body, .. } if body.stream == StreamKind::Direct && body.namespace == SEALED_NAMESPACE)
}

type FileSlices<'a> = Vec<(&'a str, &'a Path)>;

/// Partition `files` into blobs named by fresh entries (`writer_seq > known_head`) and blobs
/// named only by held entries (`writer_seq <= known_head`) that have not been dropped by
/// `log.trim`. Already-trimmed blobs are omitted so post-trim retries never leak orphans.
async fn partition_files<'a>(
    client: &RelayClient,
    database_id: &str,
    entries: &[SignedEntry],
    files: &[(&'a str, &'a Path)],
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
        let sha = file.sha256.to_hex();
        if header.writer_seq > known_head {
            fresh_digests.insert(sha);
        } else {
            held.push((header.writer_seq, sha));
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

fn select_files<'a>(files: &[(&'a str, &'a Path)], digests: &HashSet<String>) -> FileSlices<'a> {
    if digests.is_empty() {
        return Vec::new();
    }
    files
        .iter()
        .copied()
        .filter(|(sha256, _)| digests.contains(*sha256))
        .collect()
}

/// Lowest `writer_seq` among `held` not dropped by `log.trim`, or `None` when all are trimmed.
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
    fresh_files: &[(&str, &Path)],
    repair_files: &[(&str, &Path)],
) -> Result<(), String> {
    let mut tried = 0;
    loop {
        tried += 1;
        match client.append_checked(database_id, entries).await {
            Ok(counts) => return expect_all(counts, entries.len()),
            Err(error) if tried < 2 && is_missing_entry_file(&error) => {
                let retry_files = if fresh_files.is_empty() {
                    repair_files
                } else {
                    fresh_files
                };
                if retry_files.is_empty() {
                    return Err(error.message);
                }
                put_files(client, database_id, retry_files).await?;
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
    files: &[(&str, &Path)],
) -> Result<(), String> {
    for (sha256, path) in files {
        client.blob_put(database_id, sha256, path).await?;
    }
    Ok(())
}

/// Encode `entries` as one segment in memory, put it on the relay, and append the item that names
/// it. A sweep can drop the blob between the upload and the append, because nothing names it yet;
/// the relay then answers 404 for `segment.sha256` and the blob goes up once more.
async fn send_segment(
    database_id: &str,
    client: &RelayClient,
    entries: &[&SignedEntry],
) -> Result<(), String> {
    if entries.is_empty() {
        return Ok(());
    }
    let encoded = relay_protocol::encode_segment(entries)?;
    let mut tried = 0;
    loop {
        tried += 1;
        client
            .blob_put_bytes(database_id, &encoded.append.sha256, &encoded.bytes)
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
            Err(error) if tried < 2 && error.contains("HTTP 404") => {}
            Err(error) => return Err(error),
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

//! Read-back: a node with a `read` grant lists the publisher's streams, reads each from its first
//! entry, checks what the relay returned, and downloads every blob an entry names.
//!
//! The relay is untrusted transport, so the reader checks the bytes itself with the product's
//! wire code: every signature verifies, every stream is one unbroken chain from sequence 1
//! (`prev_hash` is the hash of the entry before), and the head `log.streams` lists is the hash of
//! the last entry. Each blob comes back into a file through `relay_transfer`, the node's
//! downloader, which lets the file stand only with the length and the SHA-256 its entry names.
//! This is the transport half of a restore; which entries count is the node's rule and real nodes
//! prove it.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

use futures::stream::{self, StreamExt, TryStreamExt};
use mutation_log::{entry_hash, verify_entry_signature, EntryHash, Hex32, SignedEntry};
use serde_json::{json, Value};

use crate::relay::{RelayClient, READ_LIMIT};
use crate::transfer::{attempt_line, attempts_json};
use crate::upload::UploadReport;

/// The length of the range that [`range_get`] asks for.
const RANGE_TAIL_BYTES: u64 = 1024;

/// What the reader got from the relay.
pub struct ReadBack {
    /// The publisher's streams, each from its first entry, by device id (hex).
    pub streams: BTreeMap<String, Vec<SignedEntry>>,
    /// The wall time of every `blob.get` and download.
    pub blobs_seconds: f64,
    /// One report per blob, by index: the time of `blob.get`, of the download, and every
    /// connection of the download.
    pub blob_gets: Vec<Value>,
}

impl ReadBack {
    /// The first entry of the stream of `device_hex`.
    pub fn first(&self, device_hex: &str) -> Result<&SignedEntry, String> {
        self.streams
            .get(device_hex)
            .and_then(|entries| entries.first())
            .ok_or_else(|| format!("the reader got no entry of stream {device_hex}"))
    }
}

pub async fn read_back(
    client: &RelayClient,
    up: &UploadReport,
    concurrency: usize,
    work: &Path,
) -> Result<ReadBack, String> {
    let owner = up.owner.to_hex();
    let mut streams = BTreeMap::new();
    let mut named = Vec::new();
    for listed in client.streams(&owner).await? {
        let entries = client.read(&owner, &listed.device_id, 1).await?;
        if entries.len() >= READ_LIMIT as usize {
            return Err(format!(
                "stream {} has a full page; the probe writes fewer entries",
                listed.device_id
            ));
        }
        let head = check_chain(&listed.device_id, &entries)?;
        if (entries.len() as u64, head.to_hex()) != (listed.head_seq, listed.head_hash.clone()) {
            return Err(format!(
                "log.streams lists head {} {} for stream {}, log.read ends at {} {}",
                listed.head_seq,
                listed.head_hash,
                listed.device_id,
                entries.len(),
                head.to_hex()
            ));
        }
        named.extend(entries.iter().filter_map(file_of));
        streams.insert(listed.device_id, entries);
    }
    let mut want: Vec<Hex32> = up.blobs.iter().map(|(sha256, _)| *sha256).collect();
    want.sort();
    named.sort();
    if named != want {
        return Err(format!(
            "the entries read back name {} blobs, the upload wrote {}",
            named.len(),
            want.len()
        ));
    }
    let started = Instant::now();
    let mut gets: Vec<(usize, Value)> = stream::iter(up.blobs.iter().enumerate())
        .map(|(index, (sha256, size))| get_blob(client, work, index, *sha256, *size))
        .buffer_unordered(concurrency)
        .try_collect()
        .await?;
    gets.sort_by_key(|(index, _)| *index);
    Ok(ReadBack {
        streams,
        blobs_seconds: started.elapsed().as_secs_f64(),
        blob_gets: gets.into_iter().map(|(_, get)| get).collect(),
    })
}

/// Fetch one blob into a file of the work directory with the node's downloader, which checks its
/// length and SHA-256, and report the time and every connection of the download.
async fn get_blob(
    client: &RelayClient,
    work: &Path,
    index: usize,
    sha256: Hex32,
    size: u64,
) -> Result<(usize, Value), String> {
    let hex = sha256.to_hex();
    let dest = work.join(format!("readback-{index}"));
    let fetched = client.blob_get(&hex, size, &dest).await;
    let on_disk = std::fs::metadata(&dest).map(|meta| meta.len());
    let _ = std::fs::remove_file(&dest);
    let fetched = fetched?;
    if on_disk.ok() != Some(size) {
        return Err(format!("blob {hex} came back with another length"));
    }
    let tries: Vec<String> = fetched.attempts.iter().map(attempt_line).collect();
    eprintln!(
        "blob {index}: {size} bytes, blob.get {:.3}s, download {:.3}s in {} connections [{}]",
        fetched.get_seconds,
        fetched.download_seconds,
        fetched.attempts.len(),
        tries.join("; ")
    );
    Ok((
        index,
        json!({
            "index": index,
            "bytes": size,
            "get_seconds": fetched.get_seconds,
            "download_seconds": fetched.download_seconds,
            "attempts": attempts_json(&fetched.attempts),
        }),
    ))
}

/// Ask the object store for the last bytes of the first blob with a `Range` header on its
/// presigned GET, the request the downloader sends to continue a download. A store that serves
/// ranges answers 206 with exactly those bytes; one that does not answers 200 with the whole
/// blob, and a continued download then starts over.
pub async fn range_get(client: &RelayClient, up: &UploadReport) -> Result<Value, String> {
    let (sha256, size) = up.blobs.first().ok_or("the upload wrote no blob")?;
    let meta = client.blob_get_meta(&sha256.to_hex()).await?;
    relay_transfer::validate_presigned_url(&client.base, &meta.url)?;
    let headers = relay_transfer::presigned_headers(&meta.headers, false)?;
    let start = size.saturating_sub(RANGE_TAIL_BYTES);
    let mut request = client
        .http
        .get(&meta.url)
        .header(reqwest::header::RANGE, format!("bytes={start}-"));
    for (name, value) in headers {
        request = request.header(name, value);
    }
    let mut response = request
        .send()
        .await
        .map_err(|e| format!("range get: {}", relay_transfer::describe(e, &meta.url)))?;
    let status = response.status().as_u16();
    let content_range = response
        .headers()
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    // A 200 answer carries the whole blob: its head is enough.
    let mut bytes = 0u64;
    if status == 206 {
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| format!("range get body: {}", relay_transfer::describe(e, &meta.url)))?
        {
            bytes += chunk.len() as u64;
        }
    }
    Ok(json!({
        "status": status,
        "start": start,
        "bytes": bytes,
        "expected_bytes": size - start,
        "content_range": content_range,
        "expected_content_range": format!("bytes {start}-{}/{size}", size.saturating_sub(1)),
    }))
}

/// Every signature verifies and the entries are sequence 1, 2, ... of `device_hex`, each naming
/// the hash of the one before. Returns the hash of the last entry.
fn check_chain(device_hex: &str, entries: &[SignedEntry]) -> Result<EntryHash, String> {
    let mut prev = EntryHash::ZERO;
    for (index, entry) in entries.iter().enumerate() {
        let header = entry.header();
        verify_entry_signature(entry)
            .map_err(|e| format!("stream {device_hex} entry {}: {e}", index + 1))?;
        if header.device_id.to_hex() != device_hex
            || header.writer_seq != index as u64 + 1
            || header.prev_hash != prev
        {
            return Err(format!(
                "stream {device_hex} is not one chain at entry {}",
                index + 1
            ));
        }
        prev = entry_hash(entry).map_err(|e| e.to_string())?;
    }
    if entries.is_empty() {
        return Err(format!("stream {device_hex} came back empty"));
    }
    Ok(prev)
}

/// The blob a data entry names as its file.
fn file_of(entry: &SignedEntry) -> Option<Hex32> {
    match entry {
        SignedEntry::Data { body, .. } => body.file.as_ref().map(|file| file.sha256),
        _ => None,
    }
}

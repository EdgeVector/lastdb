//! The presigned transfers of [`RelayClient`] through [`relay_transfer`], the node's own uploader
//! and downloader, so this proof measures what users run.

use std::collections::BTreeMap;
use std::path::Path;

use relay_transfer::DownloadAttempt;
use reqwest::header::{HeaderName, HeaderValue};
use serde_json::{json, Value};

use crate::relay::RelayClient;

impl RelayClient {
    /// The presigned PUT through [`relay_transfer::put_presigned`]: stall detection, a fresh
    /// connection and a bounded retry. Every try is printed to stderr and returned.
    pub(crate) async fn upload(
        &self,
        url: &str,
        headers: &BTreeMap<String, String>,
        source: &relay_transfer::UploadSource,
        size: u64,
    ) -> Result<Vec<relay_transfer::Attempt>, String> {
        let signed = signed_headers(headers, true)?;
        let client = relay_transfer::upload_client()?;
        let place = relay_transfer::place(url);
        let note = |tried: u32, attempt: &relay_transfer::Attempt| {
            eprintln!(
                "blob upload try {tried} to {place}: {} after {:.3}s with {} of {size} bytes sent; trying again",
                attempt.outcome, attempt.seconds, attempt.sent_bytes
            );
        };
        let uploaded = relay_transfer::put_presigned(&client, url, &signed, source, size, &note)
            .await
            .map_err(|failed| format!("{} ({} tries)", failed.message, failed.attempts.len()))?;
        if !uploaded.status.is_success() {
            return Err(format!(
                "blob upload HTTP {} ({} tries)",
                uploaded.status,
                uploaded.attempts.len()
            ));
        }
        Ok(uploaded.attempts)
    }
}

/// The presigned GET into the file `dest` through [`relay_transfer::get_presigned_file`], the
/// node's downloader: the bytes stream to disk, a failed try continues from the bytes it has, a
/// slow connection is replaced, and the file is checked against `size` and `sha256`. Every
/// connection that another one follows is printed to stderr, and all are returned.
pub(crate) async fn download_file(
    url: &str,
    headers: &BTreeMap<String, String>,
    sha256: &str,
    size: u64,
    dest: &Path,
) -> Result<Vec<DownloadAttempt>, String> {
    let signed = signed_headers(headers, false)?;
    let client = relay_transfer::download_client()?;
    let mut file = tokio::fs::File::create(dest)
        .await
        .map_err(|e| format!("blob file: {e}"))?;
    let place = relay_transfer::place(url);
    let note = |attempt: &DownloadAttempt| {
        eprintln!(
            "blob download from {place}: {}; continuing on a new connection",
            attempt_line(attempt)
        );
    };
    let blob = relay_transfer::Blob {
        url,
        headers: &signed,
        sha256,
        size,
        label: "blob download",
    };
    relay_transfer::get_presigned_file(&client, &blob, &mut file, &note)
        .await
        .map_err(|failed| format!("{} ({} connections)", failed.message, failed.attempts.len()))
}

/// The relay's headers of a presigned request. An upload sets its own `content-length`.
fn signed_headers(
    headers: &BTreeMap<String, String>,
    is_upload: bool,
) -> Result<Vec<(HeaderName, HeaderValue)>, String> {
    let mut signed = Vec::with_capacity(headers.len());
    for (name, value) in headers {
        if is_upload && name.eq_ignore_ascii_case("content-length") {
            continue;
        }
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| format!("presigned header name {name}: {e}"))?;
        let value =
            HeaderValue::from_str(value).map_err(|e| format!("presigned header {name}: {e}"))?;
        signed.push((name, value));
    }
    Ok(signed)
}

/// One connection of a download in words.
pub(crate) fn attempt_line(attempt: &DownloadAttempt) -> String {
    let replaced = attempt
        .replaced
        .as_ref()
        .map_or_else(String::new, |why| format!(", replaced: {why}"));
    format!(
        "{} after {:.3}s with {} bytes from byte {}{replaced}",
        attempt.outcome, attempt.seconds, attempt.received_bytes, attempt.offset
    )
}

/// The connections of a download for the report.
pub(crate) fn attempts_json(attempts: &[DownloadAttempt]) -> Value {
    attempts
        .iter()
        .map(|attempt| {
            json!({
                "seconds": attempt.seconds,
                "offset": attempt.offset,
                "received_bytes": attempt.received_bytes,
                "outcome": attempt.outcome,
                "replaced": attempt.replaced,
            })
        })
        .collect()
}

/// The tries of an upload for the report.
pub(crate) fn put_attempts_json(attempts: &[relay_transfer::Attempt]) -> Value {
    attempts
        .iter()
        .map(|attempt| {
            json!({
                "seconds": attempt.seconds,
                "sent_bytes": attempt.sent_bytes,
                "replaced": attempt.replaced,
                "outcome": attempt.outcome,
            })
        })
        .collect()
}

/// The stages of one `blob.get`: get is the relay call, download is the presigned GET.
#[derive(Debug)]
pub struct BlobGetTiming {
    pub get_seconds: f64,
    pub download_seconds: f64,
    /// Every connection of the presigned download.
    pub attempts: Vec<DownloadAttempt>,
}

/// The stages of one `blob.put`: begin and commit are relay calls, put is the presigned upload.
#[derive(Debug, Default)]
pub struct BlobPutTiming {
    pub begin_seconds: f64,
    pub put_seconds: f64,
    pub commit_seconds: f64,
    /// Every try of the presigned upload; empty when the relay already held the blob.
    pub attempts: Vec<relay_transfer::Attempt>,
}

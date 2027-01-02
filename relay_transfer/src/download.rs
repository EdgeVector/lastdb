//! The one presigned downloader of the node and the relay probe.
//!
//! A download streams into a file (or, for a small blob, into memory), hashing as the bytes pass.
//! It ends well only when the bytes are exactly `size` long and have the SHA-256 the caller named.
//!
//! A try that fails after some bytes arrived does not start over: the next try asks for the rest
//! with an HTTP `Range` header (`bytes=<offset>-`) and appends. A presigned GET signs only `host`,
//! so the object store accepts the header. A store that ignores it answers 200 with the whole
//! object; the download then starts over from byte 0 on that answer. The digest is always taken
//! over the whole file.
//!
//! Two rules end a connection:
//!
//! * Stalled: no byte for [`STALL_TIMEOUT`](crate::STALL_TIMEOUT) (the read timeout of
//!   [`download_client`](crate::download_client)). This is a failed try, [`UPLOAD_TRIES`] in all.
//! * Slow: see [`SLOW_FLOOR_BYTES_PER_SECOND`](crate::SLOW_FLOOR_BYTES_PER_SECOND). The
//!   connection is replaced by a fresh one that continues at the same offset. This is not a
//!   failed try and costs no byte already on disk.

use std::time::Instant;

use futures::StreamExt;
use reqwest::header::{HeaderName, HeaderValue, RANGE};
use reqwest::StatusCode;
use sha2::{Digest, Sha256};

use crate::head::{range_start, Head};
use crate::sink::Sink;
use crate::slow_window::{SlowRule, Window};
use crate::{describe, is_retryable_store_status, upload_backoff, UPLOAD_TRIES};

/// Upper bound on a blob read whole into memory ([`get_presigned_bytes`]).
pub const MAX_MEMORY_BLOB_BYTES: u64 = 64 * 1024 * 1024;
/// Cap on the first allocation for a body of a length the relay named.
const INITIAL_CAPACITY_CAP: u64 = 256 * 1024;

/// What to fetch: a presigned URL with its headers, and the size and SHA-256 the bytes must have.
#[derive(Clone, Copy)]
pub struct Blob<'a> {
    pub url: &'a str,
    pub headers: &'a [(HeaderName, HeaderValue)],
    /// 64 lowercase hex characters.
    pub sha256: &'a str,
    pub size: u64,
    /// Starts every error, for example `blob download`.
    pub label: &'a str,
}

/// One connection of a download.
#[derive(Clone, Debug)]
pub struct DownloadAttempt {
    /// From the start of the request to the end of this connection.
    pub seconds: f64,
    /// The first byte this connection asked for (0, or the `Range` offset of a continuation).
    pub offset: u64,
    /// The body bytes this connection delivered.
    pub received_bytes: u64,
    /// `HTTP <status>`, or why the connection failed (a stall, a transport error, a short body).
    pub outcome: String,
    /// Why the connection was replaced although it had not failed (it was slow).
    pub replaced: Option<String>,
}

/// A download that did not end with the right bytes.
#[derive(Debug)]
pub struct DownloadFailed {
    pub message: String,
    /// Final HTTP refusal from the requested URL, excluding redirects.
    pub status: Option<StatusCode>,
    pub attempts: Vec<DownloadAttempt>,
}

/// Fetch `blob` into `file`, which the caller opened empty for writing. The file holds the whole
/// blob and is flushed to the medium when this returns `Ok`; on `Err` its content is undefined
/// and the caller removes it. `on_again` hears of each connection that another one follows.
pub async fn get_presigned_file(
    client: &reqwest::Client,
    blob: &Blob<'_>,
    file: &mut tokio::fs::File,
    on_again: &(dyn Fn(&DownloadAttempt) + Sync),
    on_progress: &(dyn Fn(u64) + Sync),
) -> Result<Vec<DownloadAttempt>, DownloadFailed> {
    let mut transfer = Transfer::new(Sink::File(file));
    transfer.run(client, blob, on_again, on_progress).await?;
    Ok(transfer.attempts)
}

/// Fetch `blob` into memory. A blob over [`MAX_MEMORY_BLOB_BYTES`] is refused before any request.
pub async fn get_presigned_bytes(
    client: &reqwest::Client,
    blob: &Blob<'_>,
    on_again: &(dyn Fn(&DownloadAttempt) + Sync),
    on_progress: &(dyn Fn(u64) + Sync),
) -> Result<(Vec<u8>, Vec<DownloadAttempt>), DownloadFailed> {
    if blob.size > MAX_MEMORY_BLOB_BYTES {
        return Err(DownloadFailed {
            message: format!(
                "{}: {} bytes exceeds {MAX_MEMORY_BLOB_BYTES}-byte limit",
                blob.label, blob.size
            ),
            status: None,
            attempts: Vec::new(),
        });
    }
    let cap = usize::try_from(blob.size.min(INITIAL_CAPACITY_CAP)).unwrap_or(0);
    let mut transfer = Transfer::new(Sink::Memory(Vec::with_capacity(cap)));
    transfer.run(client, blob, on_again, on_progress).await?;
    match transfer.sink {
        Sink::Memory(bytes) => Ok((bytes, transfer.attempts)),
        Sink::File(_) => Err(DownloadFailed {
            message: format!("{}: no bytes in memory", blob.label),
            status: None,
            attempts: transfer.attempts,
        }),
    }
}

/// How one connection ended.
enum End {
    /// The body ended with every byte of the blob taken.
    Complete,
    /// The connection was slow; continue on a fresh one.
    Replace(String),
    /// A failure that a new try may not repeat.
    Retry(String),
    Fatal(String),
}

struct Transfer<'a> {
    sink: Sink<'a>,
    hasher: Sha256,
    /// The bytes in the sink, all hashed.
    count: u64,
    slow: SlowRule,
    attempts: Vec<DownloadAttempt>,
}

impl<'a> Transfer<'a> {
    fn new(sink: Sink<'a>) -> Self {
        Self {
            sink,
            hasher: Sha256::new(),
            count: 0,
            slow: SlowRule::new(),
            attempts: Vec::new(),
        }
    }

    async fn run(
        &mut self,
        client: &reqwest::Client,
        blob: &Blob<'_>,
        on_again: &(dyn Fn(&DownloadAttempt) + Sync),
        on_progress: &(dyn Fn(u64) + Sync),
    ) -> Result<(), DownloadFailed> {
        let mut failed = 0u32;
        loop {
            let offset = self.count;
            let started = Instant::now();
            let mut seen = Seen::default();
            let end = self.once(client, blob, &mut seen, on_progress).await;
            on_progress(self.count);
            let mut attempt = DownloadAttempt {
                seconds: started.elapsed().as_secs_f64(),
                offset,
                received_bytes: seen.bytes,
                outcome: seen.outcome(),
                replaced: None,
            };
            let message = match end {
                End::Complete => {
                    self.attempts.push(attempt);
                    return self.verify(blob).await;
                }
                End::Replace(why) => {
                    attempt.replaced = Some(why);
                    on_again(&attempt);
                    self.attempts.push(attempt);
                    continue;
                }
                End::Retry(message) => {
                    failed += 1;
                    attempt.outcome.clone_from(&message);
                    if failed < UPLOAD_TRIES {
                        on_again(&attempt);
                        self.attempts.push(attempt);
                        tokio::time::sleep(upload_backoff(failed)).await;
                        continue;
                    }
                    message
                }
                End::Fatal(message) => {
                    attempt.outcome.clone_from(&message);
                    message
                }
            };
            self.attempts.push(attempt);
            let mut failure = self.failed(message);
            failure.status = seen.status.filter(|status| !status.is_success());
            return Err(failure);
        }
    }

    fn failed(&mut self, message: String) -> DownloadFailed {
        DownloadFailed {
            message,
            status: None,
            attempts: std::mem::take(&mut self.attempts),
        }
    }

    /// The digest check of the whole blob, then the flush.
    async fn verify(&mut self, blob: &Blob<'_>) -> Result<(), DownloadFailed> {
        let digest = hex_lower(&std::mem::take(&mut self.hasher).finalize());
        if digest != blob.sha256 {
            return Err(self.failed(format!(
                "{} {} does not match its digest",
                blob.label, blob.sha256
            )));
        }
        if let Err(error) = self.sink.finish().await {
            return Err(self.failed(format!("blob file: {error}")));
        }
        Ok(())
    }

    async fn restart(&mut self) -> Result<(), End> {
        self.hasher = Sha256::new();
        self.count = 0;
        self.sink
            .restart()
            .await
            .map_err(|error| End::Fatal(format!("blob file: {error}")))
    }

    /// One connection: ask for the bytes from `self.count` on and take them until the body ends,
    /// the connection fails, or the slow rule replaces it.
    async fn once(
        &mut self,
        client: &reqwest::Client,
        blob: &Blob<'_>,
        seen: &mut Seen,
        on_progress: &(dyn Fn(u64) + Sync),
    ) -> End {
        let label = blob.label;
        let offset = self.count;
        let mut request = client.get(blob.url);
        for (name, value) in blob.headers {
            request = request.header(name, value);
        }
        if offset > 0 {
            request = request.header(RANGE, format!("bytes={offset}-"));
        }
        let mut window = Window::open();
        let send = request.send();
        tokio::pin!(send);
        let response = loop {
            match tokio::time::timeout_at(window.ends, &mut send).await {
                Ok(Ok(response)) => break response,
                Ok(Err(error)) => {
                    return End::Retry(format!("{label}: {}", describe(error, blob.url)))
                }
                Err(_) => {
                    if let Some(why) = self.slow.judge(&mut window) {
                        return End::Replace(format!("no answer yet: {why}"));
                    }
                }
            }
        };
        let head = Head::of(&response, blob.url);
        if let Err(end) = self.accept(blob, &head, offset, seen).await {
            return end;
        }
        let mut chunks = response.bytes_stream();
        loop {
            let Ok(next) = tokio::time::timeout_at(window.ends, chunks.next()).await else {
                on_progress(self.count);
                if let Some(why) = self.slow.judge(&mut window) {
                    return End::Replace(why);
                }
                continue;
            };
            let chunk = match next {
                Some(Ok(chunk)) => chunk,
                // Every byte arrived; an error after the last one changes nothing.
                Some(Err(_)) | None if self.count == blob.size => return End::Complete,
                Some(Err(error)) => {
                    return End::Retry(format!(
                        "{label} body: {} after {} of {} bytes",
                        describe(error, blob.url),
                        self.count,
                        blob.size
                    ))
                }
                None => {
                    return End::Retry(format!(
                        "{label} {} is shorter than the relay said: {} of {} bytes",
                        blob.sha256, self.count, blob.size
                    ))
                }
            };
            let len = chunk.len() as u64;
            if self.count.saturating_add(len) > blob.size {
                return End::Fatal(format!(
                    "{label} {} is larger than the relay said",
                    blob.sha256
                ));
            }
            self.hasher.update(&chunk);
            if let Err(error) = self.sink.write(&chunk).await {
                return End::Fatal(format!("blob file: {error}"));
            }
            self.count += len;
            seen.bytes += len;
            window.bytes += len;
            on_progress(self.count);
        }
    }

    /// Judge the head of an answer to a request for the bytes from `offset` on. A 200 answer to a
    /// `Range` request carries the whole object: the download starts over on it.
    async fn accept(
        &mut self,
        blob: &Blob<'_>,
        head: &Head,
        offset: u64,
        seen: &mut Seen,
    ) -> Result<(), End> {
        let label = blob.label;
        let status = head.status;
        if status.is_redirection() {
            return Err(End::Fatal(format!(
                "{label} unexpected redirect HTTP {status}"
            )));
        }
        if !head.same_url {
            return Err(End::Fatal(format!("{label} was answered from another URL")));
        }
        seen.status = Some(status);
        if offset > 0 && status == StatusCode::RANGE_NOT_SATISFIABLE {
            self.restart().await?;
            return Err(End::Retry(format!(
                "{label} HTTP {status} for the bytes from {offset}; starting over"
            )));
        }
        if !status.is_success() {
            let message = format!("{label} HTTP {status}");
            return Err(if is_retryable_store_status(status) {
                End::Retry(message)
            } else {
                End::Fatal(message)
            });
        }
        if offset == 0 {
            return Ok(());
        }
        if status != StatusCode::PARTIAL_CONTENT {
            seen.started_over = true;
            return self.restart().await;
        }
        if range_start(&head.content_range) != Some(offset) {
            self.restart().await?;
            return Err(End::Retry(format!(
                "{label} asked for the bytes from {offset} and got content-range {:?}; starting over",
                head.content_range
            )));
        }
        Ok(())
    }
}

/// What one connection showed, for its [`DownloadAttempt`].
#[derive(Default)]
struct Seen {
    status: Option<StatusCode>,
    bytes: u64,
    /// The store answered a `Range` request with the whole object.
    started_over: bool,
}

impl Seen {
    fn outcome(&self) -> String {
        match self.status {
            Some(status) if self.started_over => format!(
                "HTTP {} (the store ignored the range; started over)",
                status.as_u16()
            ),
            Some(status) => format!("HTTP {}", status.as_u16()),
            None => "no answer".to_owned(),
        }
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(text, "{byte:02x}");
    }
    text
}

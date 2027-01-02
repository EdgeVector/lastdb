//! Presigned blob transfers between a client and the relay's object store (such as LastDB
//! Cloud). The node's log sync and the relay probe both use this one definition, for uploads
//! ([`put_presigned`]) and for downloads ([`get_presigned_file`], [`get_presigned_bytes`]), so the
//! proof measures the transfers that users run.
//!
//! A transfer fails when the connection stalls, not when it is slow: an upload when the
//! transport takes no byte of the body (or sends no answer after the last one) for
//! [`STALL_TIMEOUT`], a download when no byte arrives for that long. Each upload uses a fresh
//! connection: a body cannot be sent again on a pooled connection that the store closed while it
//! was idle ("connection closed before message completed").
//!
//! Both do more for a connection that moves but trickles (see [`SLOW_FLOOR_BYTES_PER_SECOND`]).
//! A download replaces the connection and continues at the same byte, and a failed try continues
//! from the bytes it has, too. An upload cannot continue: the store takes a presigned PUT whole.
//! So an upload replaces only a connection that was slow from its start, where sending the blob
//! again costs under one window of work (see [`put_presigned`]).
//!
//! Both return every attempt with its duration, its bytes and its outcome, so a caller can
//! report why a transfer was slow, what it retried and what it replaced.

mod body;
mod download;
mod guard;
mod head;
mod sink;
mod slow_start;
mod slow_window;

pub use body::UploadSource;
pub use download::{
    get_presigned_bytes, get_presigned_file, Blob, DownloadAttempt, DownloadFailed,
    MAX_MEMORY_BLOB_BYTES,
};
pub use guard::{dns_resolver, presigned_headers, validate_presigned_url};
pub use slow_start::SLOW_LINK_MEMORY;
pub use slow_window::{MAX_REPLACEMENTS, SLOW_FLOOR_BYTES_PER_SECOND, SLOW_WINDOW};

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::header::{HeaderName, HeaderValue};

/// The time to open a connection to the store.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A transfer fails when it makes no progress for this long, however slow the link.
pub const STALL_TIMEOUT: Duration = Duration::from_secs(30);

/// An upload or download is tried at most this many times in all, after waits of 0.5 s and 1 s,
/// each cut to a random value between half and all of it.
pub const UPLOAD_TRIES: u32 = 3;

/// What the kernel may still hold unsent when the transport has taken the last byte of a body, and
/// the rate at which that tail is assumed to drain.
const TAIL_BYTES: u64 = 4 << 20;
const TAIL_FLOOR_BYTES_PER_SECOND: u64 = 64 << 10;

/// The wait before try `tried + 1`.
pub fn upload_backoff(tried: u32) -> Duration {
    use rand::Rng;
    let full = Duration::from_millis(500) * tried;
    rand::thread_rng().gen_range(full / 2..=full)
}

/// A store answer that a new try may change.
pub fn is_retryable_store_status(status: reqwest::StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504)
}

struct DynResolver(Arc<dyn reqwest::dns::Resolve>);

impl reqwest::dns::Resolve for DynResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        self.0.resolve(name)
    }
}

/// The client for presigned uploads: a fresh connection each time and no redirects.
pub fn upload_client() -> Result<reqwest::Client, String> {
    upload_client_with_resolver(None)
}

/// [`upload_client`] with an optional DNS resolver (used by the node to reject non-public IPs at
/// connection time and eliminate DNS-rebinding windows).
pub fn upload_client_with_resolver(
    resolver: Option<Arc<dyn reqwest::dns::Resolve>>,
) -> Result<reqwest::Client, String> {
    // trace-egress: public — presigned blob URLs; the signed headers go only to the relay.
    let mut builder = reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(0);
    if let Some(resolver) = resolver {
        builder = builder.dns_resolver(Arc::new(DynResolver(resolver)));
    }
    builder
        .build()
        .map_err(|e| format!("blob upload client: {e}"))
}

/// The client for presigned downloads: [`STALL_TIMEOUT`] per read, no idle pool, no redirects.
pub fn download_client() -> Result<reqwest::Client, String> {
    download_client_with_resolver(None)
}

/// [`download_client`] with an optional DNS resolver.
pub fn download_client_with_resolver(
    resolver: Option<Arc<dyn reqwest::dns::Resolve>>,
) -> Result<reqwest::Client, String> {
    download_builder(resolver)
        .pool_max_idle_per_host(0)
        .build()
        .map_err(|e| format!("blob download client: {e}"))
}

/// What every presigned download client has: the timeouts, no redirects, and the resolver.
fn download_builder(resolver: Option<Arc<dyn reqwest::dns::Resolve>>) -> reqwest::ClientBuilder {
    // trace-egress: public — presigned blob URLs; the signed headers go only to the relay.
    let builder = reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(STALL_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none());
    match resolver {
        Some(resolver) => builder.dns_resolver(Arc::new(DynResolver(resolver))),
        None => builder,
    }
}

/// Connections to one store that [`small_download_client_with_resolver`] keeps open between
/// blobs, and the log segments that the process fetches at once. Each takes a round trip and
/// almost no bandwidth, so the number sets the speed of a long read. It stays well below the 256
/// files that a phone app may have open.
pub const SMALL_DOWNLOADS: usize = 64;

/// The client for many small presigned downloads. It keeps its connections open between blobs:
/// with a new one for each, a blob of a few hundred bytes costs the TCP and TLS handshakes and
/// almost nothing else. A download has no body, so a kept connection that the store closed is no
/// danger to it: the request goes again. HTTP/1.1 only, so that a slow connection that is dropped
/// is really closed and the blobs beside it do not share it.
pub fn small_download_client_with_resolver(
    resolver: Option<Arc<dyn reqwest::dns::Resolve>>,
) -> Result<reqwest::Client, String> {
    download_builder(resolver)
        .http1_only()
        .pool_idle_timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(SMALL_DOWNLOADS)
        .build()
        .map_err(|e| format!("small blob download client: {e}"))
}

/// The error with its causes (`source` chain), since reqwest alone says "error sending request",
/// and the place: scheme, host and path of the URL. A presigned URL carries its signature and
/// credential in the query, so the query is never printed.
pub fn describe(error: reqwest::Error, url: &str) -> String {
    use std::error::Error as _;
    let error = error.without_url();
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        text.push_str(": ");
        text.push_str(&next.to_string());
        cause = next.source();
    }
    format!("{text} (for {})", place(url))
}

/// `scheme://host[:port]/path` of a URL, without the query or the fragment.
pub fn place(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(url) => format!(
            "{}://{}{}{}",
            url.scheme(),
            url.host_str().unwrap_or("?"),
            url.port().map_or(String::new(), |port| format!(":{port}")),
            url.path()
        ),
        Err(_) => "an unreadable URL".to_owned(),
    }
}

/// One try of an upload.
#[derive(Clone, Debug)]
pub struct Attempt {
    /// From the start of the request to its answer or its failure.
    pub seconds: f64,
    /// The bytes of the body the transport had taken.
    pub sent_bytes: u64,
    /// `HTTP <status>`, or why no answer came (a stall, a transport error).
    pub outcome: String,
    /// Why the connection was replaced although it had not failed (it was slow from its start).
    pub replaced: Option<String>,
}

/// The last answer of the store to an upload, and every try that led to it.
#[derive(Debug)]
pub struct Uploaded {
    pub status: reqwest::StatusCode,
    /// The URL of the answer: a caller checks that no redirect moved it.
    pub final_url: String,
    pub attempts: Vec<Attempt>,
}

/// An upload that got no answer in [`UPLOAD_TRIES`] tries.
#[derive(Debug)]
pub struct UploadFailed {
    pub message: String,
    pub attempts: Vec<Attempt>,
}

/// Put `source` (`size` bytes) to the presigned `url` with `headers`, through `client` (see
/// [`upload_client`]). A transient store status or a failure before an answer is tried again,
/// [`UPLOAD_TRIES`] in all; `on_retry` hears of each try that will be followed by another.
/// Any other answer ends it, a success or not: the caller judges the status and the final URL.
///
/// A connection that takes fewer bytes than the floor in its first [`SLOW_WINDOW`] and has no
/// answer by then is dropped, and the blob is sent again on a fresh one (`slow_start.rs` has the
/// rule and its bounds). That is not a failed try. `on_retry` hears of it too, with
/// [`Attempt::replaced`] set.
pub async fn put_presigned(
    client: &reqwest::Client,
    url: &str,
    headers: &[(HeaderName, HeaderValue)],
    source: &UploadSource,
    size: u64,
    on_retry: &(dyn Fn(u32, &Attempt) + Sync),
    on_progress: &(dyn Fn(u64) + Sync),
) -> Result<Uploaded, UploadFailed> {
    let mut attempts = Vec::new();
    let mut failed = 0u32;
    let mut slow = slow_start::SlowStart::new();
    loop {
        let sent = u32::try_from(attempts.len()).unwrap_or(u32::MAX) + 1;
        let (result, attempt) =
            put_once(client, url, headers, source, size, &mut slow, on_progress).await;
        attempts.push(attempt.clone());
        if attempt.replaced.is_some() {
            on_retry(sent, &attempt);
            continue;
        }
        let again = match &result {
            Ok((status, _)) => is_retryable_store_status(*status),
            Err(_) => true,
        };
        if again {
            failed += 1;
        }
        if again && failed < UPLOAD_TRIES {
            on_retry(sent, &attempt);
            tokio::time::sleep(upload_backoff(failed)).await;
            continue;
        }
        return match result {
            Ok((status, final_url)) => Ok(Uploaded {
                status,
                final_url,
                attempts,
            }),
            Err(message) => Err(UploadFailed { message, attempts }),
        };
    }
}

type Answer = Result<(reqwest::StatusCode, String), String>;

async fn put_once(
    client: &reqwest::Client,
    url: &str,
    headers: &[(HeaderName, HeaderValue)],
    source: &UploadSource,
    size: u64,
    slow: &mut slow_start::SlowStart,
    on_progress: &(dyn Fn(u64) + Sync),
) -> (Answer, Attempt) {
    let taken = Arc::new(AtomicU64::new(0));
    let body = source.body(Arc::clone(&taken));
    let mut upload = client.put(url).header("content-length", size).body(body);
    for (name, value) in headers {
        upload = upload.header(name, value);
    }
    let started = Instant::now();
    let mut replaced = None;
    let result = tokio::select! {
        sent = upload.send() => sent
            .map(|response| (response.status(), response.url().as_str().to_owned()))
            .map_err(|e| {
                format!(
                    "blob upload: {} after {} s with {} of {size} bytes sent",
                    describe(e, url),
                    started.elapsed().as_secs(),
                    taken.load(Ordering::Relaxed)
                )
            }),
        message = stalled(&taken, size, url, on_progress) => Err(message),
        why = slow.replace_after_first_window(&taken) => {
            replaced = Some(why.clone());
            Err(format!("blob upload replaced: {why} (for {})", place(url)))
        }
    };
    on_progress(taken.load(Ordering::Relaxed));
    let attempt = Attempt {
        seconds: started.elapsed().as_secs_f64(),
        sent_bytes: taken.load(Ordering::Relaxed),
        outcome: match &result {
            Ok((status, _)) => format!("HTTP {}", status.as_u16()),
            Err(message) => message.clone(),
        },
        replaced,
    };
    (result, attempt)
}

/// Fails when `taken`, the bytes the transport has taken from an upload body, does not move for
/// [`STALL_TIMEOUT`]. Once the whole body is taken it waits for the answer that long, plus the
/// time the tail in the send buffer needs at the floor rate.
async fn stalled(
    taken: &AtomicU64,
    size: u64,
    url: &str,
    on_progress: &(dyn Fn(u64) + Sync),
) -> String {
    let tail = Duration::from_secs(size.min(TAIL_BYTES) / TAIL_FLOOR_BYTES_PER_SECOND);
    let (mut last, mut moved) = (0, Instant::now());
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let now = taken.load(Ordering::Relaxed);
        on_progress(now);
        let allowed = if now >= size {
            STALL_TIMEOUT + tail
        } else {
            STALL_TIMEOUT
        };
        if now != last {
            (last, moved) = (now, Instant::now());
        } else if moved.elapsed() >= allowed {
            return format!(
                "blob upload stalled for {} s with {last} of {size} bytes sent (for {})",
                moved.elapsed().as_secs(),
                place(url)
            );
        }
    }
}

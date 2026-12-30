//! Unauthenticated ciphertext reads from a dedicated, uncached R2 origin.

use std::time::Duration;

use cloud_log_storage::{open_object, ObjectKey, StreamEnd, STREAM_END_LIMIT};
use reqwest::{header, StatusCode, Url};

use crate::log_sync::personal::incoming::Checked;

/// A bounded ciphertext download and its opaque provider ETag when present.
#[derive(Debug)]
pub struct Downloaded {
    pub bytes: Vec<u8>,
    pub etag: Option<String>,
}

/// Distinguishes a genuine uncached miss from every other read outcome.
/// Callers must never treat a `Result::Err` as absence.
#[derive(Debug)]
pub enum Fetch {
    /// Exact object body from an uncached origin.
    Found(Downloaded),
    /// Uncached HTTP 404 only. Cache hits, denials, timeouts and integrity failures are errors.
    Missing,
}

/// The read origin has no LastDB credentials and no bucket-write permissions.
pub struct DirectRead {
    origin: Url,
    configured_origin: String,
    http: reqwest::Client,
}

impl DirectRead {
    /// Create a reader for one dedicated HTTPS origin. No redirects, query or path prefix.
    ///
    /// # Errors
    /// Refuses an unsafe origin or a client setup failure.
    pub fn new(configured: &str) -> Result<Self, String> {
        let origin = Url::parse(configured).map_err(|_| "invalid direct R2 read origin")?;
        if origin.scheme() != "https"
            || origin.host().is_none()
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.query().is_some()
            || origin.fragment().is_some()
            || origin.path() != "/"
        {
            return Err("direct R2 reads require a dedicated HTTPS origin".into());
        }
        // trace-egress: public — only an opaque object path; no account token or node key.
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "cannot build direct R2 read client")?;
        Ok(Self {
            origin,
            configured_origin: configured.to_owned(),
            http,
        })
    }

    /// The exact configured spelling, which binds enrollment records.
    pub(super) fn configured_origin(&self) -> &str {
        &self.configured_origin
    }

    /// Fetch a single object. Only an uncached 404 is [`Fetch::Missing`].
    ///
    /// # Errors
    /// Refuses caching signals, denials, transport errors, partial responses and overlarge objects.
    /// Those failures are never a genuine miss.
    pub async fn get(&self, object: &ObjectKey, max_bytes: usize) -> Result<Fetch, String> {
        self.get_within(object, max_bytes)
            .await?
            .ok_or_else(|| "direct R2 object exceeds its read limit".into())
    }

    /// As [`Self::get`], with `None` for an object larger than `max_bytes`.
    async fn get_within(
        &self,
        object: &ObjectKey,
        max_bytes: usize,
    ) -> Result<Option<Fetch>, String> {
        let mut url = self.origin.clone();
        url.set_path(&format!("/{}", object.as_str()));
        super::metrics::record(super::metrics::Event::Get);
        // trace-egress: public — only an opaque path; no auth headers or credentials.
        let mut response = self
            .http
            .get(url)
            .header(header::CACHE_CONTROL, "no-cache, no-store")
            .send()
            .await
            .map_err(|_| "direct R2 read failed; not a genuine miss")?;
        refuse_cached(&response)?;
        match response.status() {
            StatusCode::NOT_FOUND => return Ok(Some(Fetch::Missing)),
            StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => {
                return Err("direct R2 read denied; not a genuine miss".into());
            }
            StatusCode::OK => {}
            status => {
                return Err(format!(
                    "direct R2 read returned HTTP {status}; not a genuine miss"
                ));
            }
        }
        let etag = response
            .headers()
            .get(header::ETAG)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        if response
            .content_length()
            .is_some_and(|len| len > max_bytes as u64)
        {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "direct R2 body read failed; not a genuine miss")?
        {
            if chunk.len() > max_bytes.saturating_sub(bytes.len()) {
                return Ok(None);
            }
            bytes.extend_from_slice(&chunk);
        }
        super::metrics::trace::read(&self.origin, object, &bytes);
        Ok(Some(Fetch::Found(Downloaded { bytes, etag })))
    }

    /// The number in the end file of the stream that `file` belongs to. `None` when there is no
    /// end file.
    ///
    /// # Errors
    /// Refuses any transport failure and a malformed end file.
    pub(super) async fn stream_end(&self, file: &ObjectKey) -> Result<Option<StreamEnd>, String> {
        let object = file.stream_end().ok_or("not a direct R2 log file")?;
        let Fetch::Found(raw) = self.get(&object, STREAM_END_LIMIT).await? else {
            return Ok(None);
        };
        serde_json::from_slice(&raw.bytes)
            .map(Some)
            .map_err(|_| "invalid direct R2 stream end file".into())
    }

    /// Fetch and open one log file of at most `max_bytes`. The caller checks the signed chain
    /// in file order.
    ///
    /// # Errors
    /// Refuses any transport failure and a file that does not open for its name.
    pub(super) async fn open_file(
        &self,
        object: &ObjectKey,
        read_key: &[u8; 32],
        max_bytes: usize,
    ) -> Result<LogFile, String> {
        let asked = std::time::Instant::now();
        // Unified seal v1 overhead is small; decode_bundle independently checks the segment limit.
        let download = match self.get_within(object, max_bytes + 64).await? {
            Some(Fetch::Found(download)) => download,
            Some(Fetch::Missing) => return Ok(LogFile::Missing),
            None => return Ok(LogFile::Larger),
        };
        let bytes = open_object(object, read_key, &download.bytes)
            .map_err(|_| "direct R2 bundle does not open for the expected file")?;
        Ok(LogFile::Found(OpenedFile {
            bytes,
            asked,
            checked: Checked::default(),
        }))
    }
}

/// The answer to one request for a log file.
pub(super) enum LogFile {
    Found(OpenedFile),
    /// The writer has not published it.
    Missing,
    /// It is larger than the request allowed.
    Larger,
}

/// The plaintext of one log file, and when it was asked for.
pub(super) struct OpenedFile {
    pub(super) bytes: Vec<u8>,
    pub(super) asked: std::time::Instant,
    /// The attachments it names that the relay said it holds.
    pub(super) checked: Checked,
}

fn refuse_cached(response: &reqwest::Response) -> Result<(), String> {
    if response.headers().contains_key(header::AGE) {
        return Err("direct R2 read origin returned a cache Age header".into());
    }
    // Even MISS is cache-eligible and may populate a negative cache. Match
    // the dedicated read origin's uncached policy for both 200 and 404.
    for value in response.headers().get_all("cf-cache-status") {
        let status = value
            .to_str()
            .map_err(|_| "direct R2 cache status is malformed")?;
        if !status.eq_ignore_ascii_case("BYPASS") && !status.eq_ignore_ascii_case("DYNAMIC") {
            return Err("direct R2 read origin did not bypass the cache".into());
        }
    }
    Ok(())
}

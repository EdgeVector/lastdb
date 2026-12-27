//! Unauthenticated ciphertext reads from a dedicated, uncached R2 origin.

use std::time::Duration;

use cloud_log_storage::{decode_bundle, open_object, BundleCursor, DecodedBundle, ObjectKey};
use reqwest::{header, StatusCode, Url};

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
            StatusCode::NOT_FOUND => return Ok(Fetch::Missing),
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
            return Err("direct R2 object exceeds its read limit".into());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "direct R2 body read failed; not a genuine miss")?
        {
            if chunk.len() > max_bytes.saturating_sub(bytes.len()) {
                return Err("direct R2 object exceeds its read limit".into());
            }
            bytes.extend_from_slice(&chunk);
        }
        super::metrics::trace::read(&self.origin, object, &bytes);
        Ok(Fetch::Found(Downloaded { bytes, etag }))
    }

    /// Ask for exactly the file named by the file cursor, then verify the signed mutation chain.
    ///
    /// # Errors
    /// Refuses any transport or verification failure without advancing the supplied cursor.
    pub async fn poll_bundle(
        &self,
        owner: &str,
        generation: &str,
        read_key: &[u8; 32],
        expected: BundleCursor,
    ) -> Result<Option<DecodedBundle>, String> {
        self.poll_file(
            &ObjectKey::bundle(
                owner,
                &expected.database.to_hex(),
                generation,
                &expected.stream.to_hex(),
                expected.next_bundle_index,
            )?,
            read_key,
            expected,
        )
        .await
    }

    /// Ask for exactly the proposal file named by the file cursor.
    ///
    /// # Errors
    /// Refuses any transport or verification failure without advancing the supplied cursor.
    pub async fn poll_proposal(
        &self,
        owner: &str,
        generation: &str,
        read_key: &[u8; 32],
        expected: BundleCursor,
    ) -> Result<Option<DecodedBundle>, String> {
        self.poll_file(
            &ObjectKey::proposal(
                owner,
                &expected.database.to_hex(),
                generation,
                &expected.stream.to_hex(),
                expected.next_bundle_index,
            )?,
            read_key,
            expected,
        )
        .await
    }

    async fn poll_file(
        &self,
        object: &ObjectKey,
        read_key: &[u8; 32],
        expected: BundleCursor,
    ) -> Result<Option<DecodedBundle>, String> {
        // Unified seal v1 overhead is small; decode_bundle independently checks the segment limit.
        let max = relay_protocol::MAX_SEGMENT_BYTES as usize + 64;
        let started = std::time::Instant::now();
        let Fetch::Found(download) = self.get(object, max).await? else {
            return Ok(None);
        };
        super::metrics::record(super::metrics::Event::Found(started));
        let plaintext = open_object(object, read_key, &download.bytes)
            .map_err(|_| "direct R2 bundle does not open for the expected file")?;
        decode_bundle(&plaintext, expected).map(Some)
    }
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

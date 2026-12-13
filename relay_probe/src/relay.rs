//! Relay client: OpenAPI `nodeSignature` over `log.*` and `blob.*`. Presigned transfers go through
//! [`relay_transfer`], the node's own uploader and downloader: what users run.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use app_identity_crypto::SigningKey;
use bytes::Bytes;
use mutation_log::{DatabaseId, DeviceId, SignedEntry};
use relay_protocol::{
    BlobGet, BlobGetAnswer, BlobGetRequest, BlobPut, BlobPutRequest, BlobPutStage, Endpoint,
    LogAppend, LogAppendRequest, LogRead, LogReadRequest, LogStreams, LogStreamsRequest, LogTrim,
    LogTrimAnswer, LogTrimRequest, ReadItem, Route, SignInput, MAX_BATCH, MAX_BATCH_U32,
};
use serde_json::Value;

use crate::identity::{nonce_hex, now_ms, Actor};
use crate::transfer;
pub use crate::transfer::{BlobGetTiming, BlobPutTiming};

const ATTEMPTS: u32 = 4;
const APPEND_BATCH: usize = MAX_BATCH;
/// Largest `log.read` page the relay protocol allows.
pub const READ_LIMIT: u32 = MAX_BATCH_U32;

/// Shared HTTP client for relay calls. Presigned transfers use [`relay_transfer`] clients.
pub fn http_client() -> Result<reqwest::Client, String> {
    // trace-egress: public — relay origin comes from RELAY_URL; only signed headers, no secrets.
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(180))
        .build()
        .map_err(|e| format!("http client: {e}"))
}

pub use relay_protocol::StreamHead; // One line of `log.streams`.

/// `LASTDB_RELAY_PROBE_PROTOCOL` `4`, `3`, or `2`, else `1`; only path and signed protocol differ.
fn protocol() -> &'static str {
    match std::env::var("LASTDB_RELAY_PROBE_PROTOCOL").as_deref() {
        Ok("4") => relay_protocol::PROTOCOL,
        Ok("3") => relay_protocol::v3::PROTOCOL,
        Ok("2") => relay_protocol::v2::PROTOCOL,
        _ => relay_protocol::v1::PROTOCOL,
    }
}

/// The path of `route` under the protocol the probe speaks.
fn route_path(route: Route) -> &'static str {
    match protocol() {
        relay_protocol::PROTOCOL => route.path(),
        relay_protocol::v3::PROTOCOL => relay_protocol::v3::path(route),
        relay_protocol::v2::PROTOCOL => relay_protocol::v2::path(route),
        _ => relay_protocol::v1::path(route),
    }
}

struct Failure {
    message: String,
    retryable: bool,
}

/// Signed relay client for one `(node_key, device_id)` caller and one database.
#[derive(Clone)]
pub struct RelayClient {
    pub(crate) base: String,
    pub(crate) http: reqwest::Client,
    signing_key: SigningKey,
    node_key_hex: String,
    pub(crate) database_hex: String,
    device_hex: String,
}

impl RelayClient {
    pub fn new(
        base: &str,
        http: &reqwest::Client,
        actor: &Actor,
        database_id: DatabaseId,
        device_id: DeviceId,
    ) -> Self {
        Self {
            base: base.trim_end_matches('/').to_owned(),
            http: http.clone(),
            signing_key: actor.signing_key.clone(),
            node_key_hex: actor.node_key_hex(),
            database_hex: database_id.to_hex(),
            device_hex: device_id.to_hex(),
        }
    }

    /// `log.append`, split into relay-sized batches.
    pub async fn append(&self, entries: &[SignedEntry]) -> Result<(), String> {
        for chunk in entries.chunks(APPEND_BATCH) {
            let request = LogAppendRequest::entries(self.database_hex.clone(), chunk.to_vec());
            self.call::<LogAppend>(&request).await?;
        }
        Ok(())
    }

    /// Probe-only quarantine: `log.append` of raw JSON that cannot deserialize as
    /// `SignedEntry` (retired kinds, missing fields). Posts outside the typed request.
    pub async fn append_values(&self, values: &[Value]) -> Result<(), String> {
        let path = route_path(LogAppend::ROUTE);
        for chunk in values.chunks(APPEND_BATCH) {
            let body = serde_json::json!({
                "database_id": self.database_hex,
                "entries": chunk,
            });
            let raw = serde_json::to_vec(&body).map_err(|e| format!("encode body: {e}"))?;
            let mut last = String::new();
            let mut ok = false;
            for attempt in 0..ATTEMPTS {
                if attempt > 0 {
                    backoff(attempt).await;
                }
                match self.post_once(path, &raw).await {
                    Ok(_) => {
                        ok = true;
                        break;
                    }
                    Err(failure) if failure.retryable => {
                        eprintln!("relay {path} try {}: {}", attempt + 1, failure.message);
                        last = failure.message;
                    }
                    Err(failure) => return Err(failure.message),
                }
            }
            if !ok {
                return Err(last);
            }
        }
        Ok(())
    }

    /// One `log.trim` call for the snapshot entry at `writer_seq` of stream `device_hex`.
    pub async fn trim(&self, device_hex: &str, writer_seq: u64) -> Result<LogTrimAnswer, String> {
        let request = LogTrimRequest {
            database_id: self.database_hex.clone(),
            device_id: device_hex.to_owned(),
            writer_seq,
        };
        self.call::<LogTrim>(&request).await
    }

    /// `log.read` of one device stream from `from_seq`.
    pub async fn read(
        &self,
        writer_key: &str,
        device_hex: &str,
        from_seq: u64,
    ) -> Result<Vec<SignedEntry>, String> {
        self.read_page(LogReadRequest {
            database_id: self.database_hex.clone(),
            writer_key: Some(writer_key.to_owned()),
            device_id: Some(device_hex.to_owned()),
            from_seq: Some(from_seq),
            cursor: None,
            limit: Some(READ_LIMIT),
        })
        .await
    }

    /// `log.read` of every device of `writer_key` from seq 1 (no `device_id`).
    pub async fn read_writer(&self, writer_key: &str) -> Result<Vec<SignedEntry>, String> {
        self.read_page(LogReadRequest {
            database_id: self.database_hex.clone(),
            writer_key: Some(writer_key.to_owned()),
            limit: Some(READ_LIMIT),
            ..LogReadRequest::default()
        })
        .await
    }

    /// One `log.read` page of inline entries. This client never appends a log segment, so a
    /// segment in the page is an error.
    async fn read_page(&self, request: LogReadRequest) -> Result<Vec<SignedEntry>, String> {
        let answer = self.call::<LogRead>(&request).await?;
        answer
            .entries
            .into_iter()
            .map(|item| match item {
                ReadItem::Entry(entry) => Ok(*entry),
                ReadItem::Segment { .. } => {
                    Err("log.read entries: a log segment, which this client does not read".into())
                }
            })
            .collect()
    }

    /// `log.streams`: the device streams of `writer_key`, sorted by device id.
    pub async fn streams(&self, writer_key: &str) -> Result<Vec<StreamHead>, String> {
        self.list_streams(Some(writer_key)).await
    }

    pub(crate) async fn fence_streams(&self) -> Result<Vec<StreamHead>, String> {
        let streams = self.list_streams(None).await?;
        if streams.iter().any(|head| head.writer_key.is_none()) {
            return Err("database stream listing omitted the writer".into());
        }
        Ok(streams)
    }

    async fn list_streams(&self, writer_key: Option<&str>) -> Result<Vec<StreamHead>, String> {
        let request = LogStreamsRequest {
            database_id: self.database_hex.clone(),
            writer_key: writer_key.map(str::to_owned),
        };
        Ok(self.call::<LogStreams>(&request).await?.streams)
    }

    /// A `blob.put` request of one stage for this client's database.
    pub(crate) fn blob_put_request(
        &self,
        sha256: &str,
        bytes: u64,
        stage: BlobPutStage,
    ) -> BlobPutRequest {
        BlobPutRequest {
            database_id: self.database_hex.clone(),
            sha256: sha256.to_owned(),
            bytes,
            stage,
        }
    }

    /// `blob.put` begin, presigned upload, commit.
    pub async fn blob_put(&self, sha256: &str, body: Bytes) -> Result<(), String> {
        self.blob_put_timed(sha256, Arc::from(body.as_ref()))
            .await
            .map(|_| ())
    }

    /// [`Self::blob_put`] with the time of each stage and every try of the upload.
    pub async fn blob_put_timed(
        &self,
        sha256: &str,
        body: Arc<[u8]>,
    ) -> Result<BlobPutTiming, String> {
        let size = body.len() as u64;
        let started = Instant::now();
        let begin = self
            .call::<BlobPut>(&self.blob_put_request(sha256, size, BlobPutStage::Begin))
            .await?;
        let begin_seconds = started.elapsed().as_secs_f64();
        if begin.upload.is_none() && begin.sha256 == sha256 {
            return Ok(BlobPutTiming {
                begin_seconds,
                ..BlobPutTiming::default()
            });
        }
        let upload = begin.upload.ok_or("blob.put begin has no upload.url")?;
        let put_started = Instant::now();
        let attempts = self
            .upload(
                &upload.url,
                &upload.headers,
                &relay_transfer::UploadSource::Bytes(body),
                size,
            )
            .await?;
        let put_seconds = put_started.elapsed().as_secs_f64();
        let commit_started = Instant::now();
        self.call::<BlobPut>(&self.blob_put_request(sha256, size, BlobPutStage::Commit))
            .await?;
        Ok(BlobPutTiming {
            begin_seconds,
            put_seconds,
            commit_seconds: commit_started.elapsed().as_secs_f64(),
            attempts,
        })
    }

    /// `blob.get`, then the presigned download into the file `dest` through the node's downloader
    /// ([`transfer::download_file`]). `dest` holds the blob, checked against `expect_size` and
    /// `sha256`, when this returns `Ok`.
    pub async fn blob_get(
        &self,
        sha256: &str,
        expect_size: u64,
        dest: &Path,
    ) -> Result<BlobGetTiming, String> {
        let started = Instant::now();
        let meta = self.blob_get_meta(sha256).await?;
        let get_seconds = started.elapsed().as_secs_f64();
        if meta.bytes != expect_size {
            return Err(format!(
                "blob.get size differs from the uploaded blob for {sha256}"
            ));
        }
        let download_started = Instant::now();
        let attempts = transfer::download_file(
            &self.base,
            &meta.url,
            &meta.headers,
            sha256,
            expect_size,
            dest,
        )
        .await?;
        Ok(BlobGetTiming {
            get_seconds,
            download_seconds: download_started.elapsed().as_secs_f64(),
            attempts,
        })
    }

    /// The answer of `blob.get`: the presigned URL of the blob, its headers and its length.
    pub(crate) async fn blob_get_meta(&self, sha256: &str) -> Result<BlobGetAnswer, String> {
        let request = BlobGetRequest {
            database_id: self.database_hex.clone(),
            sha256: sha256.to_owned(),
        };
        self.call::<BlobGet>(&request).await
    }

    /// Send `request` to the route of `E` and parse its 200 answer, retrying a transport failure,
    /// a 5xx and a 429.
    pub(crate) async fn call<E: Endpoint>(
        &self,
        request: &E::Request,
    ) -> Result<E::Answer, String> {
        let path = route_path(E::ROUTE);
        let raw = serde_json::to_vec(request).map_err(|e| format!("encode body: {e}"))?;
        let mut last = String::new();
        for attempt in 0..ATTEMPTS {
            if attempt > 0 {
                backoff(attempt).await;
            }
            match self.post_once(path, &raw).await {
                Ok(text) => {
                    return serde_json::from_str(&text)
                        .map_err(|e| format!("relay {path} json: {e}"));
                }
                Err(failure) if failure.retryable => {
                    eprintln!("relay {path} try {}: {}", attempt + 1, failure.message);
                    last = failure.message;
                }
                Err(failure) => return Err(failure.message),
            }
        }
        Err(last)
    }

    /// One signed POST: the text of a 200 answer.
    async fn post_once(&self, path: &str, raw: &[u8]) -> Result<String, Failure> {
        let mut req = self
            .http
            .post(format!("{}{path}", self.base))
            .body(raw.to_vec());
        for (name, value) in self.sign_headers(path, raw) {
            req = req.header(name, value);
        }
        let resp = req.send().await.map_err(|e| Failure {
            message: format!("relay {path}: {e}"),
            retryable: true,
        })?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| Failure {
            message: format!("relay {path} body: {e}"),
            retryable: true,
        })?;
        if !status.is_success() {
            return Err(Failure {
                message: format!("relay {path} HTTP {status}: {text}"),
                retryable: retry_status(status),
            });
        }
        Ok(text)
    }

    /// [`relay_protocol::signed_message`] signed by this client's node key.
    fn sign_headers(&self, path: &str, raw: &[u8]) -> [(&'static str, String); 8] {
        let nonce = nonce_hex();
        let sign = match protocol() {
            relay_protocol::PROTOCOL => relay_protocol::sign_request_headers,
            relay_protocol::v3::PROTOCOL => relay_protocol::v3::sign_request_headers,
            relay_protocol::v2::PROTOCOL => relay_protocol::v2::sign_request_headers,
            _ => relay_protocol::v1::sign_request_headers,
        };
        sign(
            &self.signing_key,
            &SignInput {
                node_key: &self.node_key_hex,
                device_id: &self.device_hex,
                database_id: &self.database_hex,
                path,
                body: raw,
                issued_at_secs: now_ms() / 1000,
                nonce: &nonce,
            },
        )
    }
}

fn retry_status(status: reqwest::StatusCode) -> bool {
    status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS
}

async fn backoff(attempt: u32) {
    tokio::time::sleep(Duration::from_millis(250u64 << attempt)).await;
}

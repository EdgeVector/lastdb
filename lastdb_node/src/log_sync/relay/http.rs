//! Request signing, bounded response reading, and retry classification for [`super::RelayClient`].

use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use app_identity_crypto::{hex_lower, SigningKey};
use relay_protocol::{
    sign_request_headers, Endpoint, ErrorAnswer, ErrorCode, LogRead, LogReadRequest, SignInput,
};

use super::RelayClient;

/// Bounded retries with 250/500/1000 ms jittered waits (at most 1.75 s total).
const RETRIES: u32 = 3;
const RETRY_BASE: Duration = Duration::from_millis(250);
const FAST_TRANSPORT_LIMIT: Duration = Duration::from_secs(5);
/// Maximum JSON response payload read from `/relay/v1/*` routes (8 MiB above the 6 MiB wire cap).
const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Per-process bound for optional local relay HTTP accounting.
const MAX_RELAY_METRIC_RECORDS: usize = 2048;
const MAX_RELAY_METRIC_FILE_BYTES: u64 = 2 * 1024 * 1024;
const MAX_RELAY_METRIC_LINE_BYTES: usize = 512;

#[derive(Default)]
struct RelayMetricWriterState {
    records_written: usize,
    overflow_reported: bool,
}

/// Record one actual signed API attempt to a runner-local file when explicitly enabled.
/// Each process writes its own JSONL file, so concurrent nodes never share an append cursor.
fn record_relay_http_attempt(
    route: &str,
    attempt: u32,
    status: Option<u16>,
    request_body_bytes: usize,
    response_body_bytes: usize,
) {
    let Some(prefix) = std::env::var_os("LASTDB_RELAY_HTTP_METRICS_FILE") else {
        return;
    };
    static STATE: OnceLock<Mutex<RelayMetricWriterState>> = OnceLock::new();
    let mut state = STATE
        .get_or_init(|| Mutex::new(RelayMetricWriterState::default()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let prefix = prefix.to_string_lossy();
    let path = PathBuf::from(format!("{prefix}.{}.jsonl", std::process::id()));

    if state.records_written >= MAX_RELAY_METRIC_RECORDS {
        if !state.overflow_reported {
            let mut line = br#"{"version":1,"truncated":true,"reason":"attempt_cap"}"#.to_vec();
            line.push(b'\n');
            if append_relay_metric_line(&path, &line) {
                state.overflow_reported = true;
            }
        }
        return;
    }

    let record = serde_json::json!({
        "version": 1,
        "run_id": std::env::var("GITHUB_RUN_ID").ok(),
        "method": "POST",
        "route": route,
        "attempt": attempt,
        "status": status,
        "request_body_bytes": request_body_bytes,
        "response_body_bytes": response_body_bytes,
    });
    let Ok(mut line) = serde_json::to_vec(&record) else {
        return;
    };
    line.push(b'\n');
    if line.len() > MAX_RELAY_METRIC_LINE_BYTES {
        return;
    }
    if append_relay_metric_line(&path, &line) {
        state.records_written += 1;
    }
}

/// Append one small line under the per-process mutex, refusing to grow past the fixed cap.
fn append_relay_metric_line(path: &PathBuf, line: &[u8]) -> bool {
    if line.len() > MAX_RELAY_METRIC_LINE_BYTES {
        return false;
    }
    let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
        return false;
    };
    let Ok(metadata) = file.metadata() else {
        return false;
    };
    if metadata.len().saturating_add(line.len() as u64) > MAX_RELAY_METRIC_FILE_BYTES {
        return false;
    }
    file.write_all(line).is_ok()
}

/// A relay call that failed: the text a caller prints, and the relay's answer when it gave one
/// other than 200.
pub(in crate::log_sync) struct CallError {
    pub(in crate::log_sync) message: String,
    /// The HTTP status of the relay's answer, when it answered other than 200.
    pub(in crate::log_sync) status: Option<u16>,
    /// The body of that answer, when it is an [`ErrorAnswer`].
    pub(in crate::log_sync) answer: Option<ErrorAnswer>,
}

impl CallError {
    pub(super) fn text(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: None,
            answer: None,
        }
    }

    /// The relay's error answer, when it answered with `status`.
    pub(in crate::log_sync) fn refusal(&self, status: u16) -> Option<&ErrorAnswer> {
        self.answer.as_ref().filter(|_| self.status == Some(status))
    }
}

impl From<CallError> for String {
    fn from(error: CallError) -> Self {
        error.message
    }
}

impl RelayClient {
    /// A 426 with the protocol's upgrade code, even when a higher layer wrapped its error.
    pub(in crate::log_sync) fn take_upgrade(&self, database_id: &str) -> Option<String> {
        self.upgrades
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(database_id)
    }

    /// A non-transient 4xx refusal status observed for `database_id` during the last turn.
    pub(in crate::log_sync) fn take_permanent(&self, database_id: &str) -> Option<u16> {
        self.permanent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(database_id)
    }

    /// Send `request` to the route of `E` and parse its 200 answer.
    pub(in crate::log_sync) async fn call<E: Endpoint>(
        &self,
        request: &E::Request,
    ) -> Result<E::Answer, String> {
        self.call_tracked::<E>(request)
            .await
            .map(|(answer, _)| answer)
            .map_err(String::from)
    }

    /// True when `seq` on this device's own stream was dropped by `log.trim` (`410 trimmed`).
    pub(in crate::log_sync) async fn own_entry_trimmed(
        &self,
        database_id: &str,
        seq: u64,
    ) -> Result<bool, String> {
        let request = LogReadRequest {
            database_id: database_id.to_owned(),
            writer_key: Some(self.node_key_hex.clone()),
            device_id: Some(self.device_id.clone()),
            from_seq: Some(seq),
            cursor: None,
            limit: Some(1),
        };
        match self.call_tracked::<LogRead>(&request).await {
            Ok(_) => Ok(false),
            Err(error)
                if error
                    .refusal(410)
                    .is_some_and(|answer| answer.code == ErrorCode::Trimmed) =>
            {
                Ok(true)
            }
            Err(error) => Err(error.message),
        }
    }

    /// [`Self::call`], with whether the request was sent more than once, and the relay's error
    /// answer on a refusal.
    pub(in crate::log_sync) async fn call_tracked<E: Endpoint>(
        &self,
        request: &E::Request,
    ) -> Result<(E::Answer, bool), CallError> {
        let path = E::ROUTE.path();
        let database_id = E::database_id(request);
        self.permanent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(database_id);
        let raw =
            serde_json::to_vec(request).map_err(|_| CallError::text("cannot encode relay body"))?;
        let url = format!("{}{path}", self.base);
        let mut retried = 0;
        loop {
            // Every try is signed again: the relay consumes the nonce of a request it refuses,
            // and it rejects a replayed nonce and a request issued too long ago.
            let headers = sign_headers(
                &self.signing_key,
                &self.node_key_hex,
                &self.device_id,
                database_id,
                path,
                &raw,
            );
            let mut req = self.http.post(&url).body(raw.clone());
            for (name, value) in headers {
                req = req.header(name, value);
            }
            let started = Instant::now();
            let resp = match req.send().await {
                Ok(resp) => resp,
                Err(e) if retried < RETRIES && retryable_transport(&e, started.elapsed()) => {
                    record_relay_http_attempt(path, retried + 1, None, raw.len(), 0);
                    tokio::time::sleep(retry_wait(retried)).await;
                    retried += 1;
                    continue;
                }
                Err(e) => {
                    record_relay_http_attempt(path, retried + 1, None, raw.len(), 0);
                    return Err(CallError::text(format!(
                        "relay request failed: {}",
                        crate::log_sync::blob_transfer::describe(e, &url)
                    )));
                }
            };
            let status = resp.status();
            self.note_answer(status.is_success(), resp.headers());
            let (text, response_body_bytes) = match read_bounded_text(resp, path).await {
                Ok(Ok((text, bytes))) => (text, bytes),
                Ok(Err((limit_err, bytes))) => {
                    record_relay_http_attempt(
                        path,
                        retried + 1,
                        Some(status.as_u16()),
                        raw.len(),
                        bytes,
                    );
                    return Err(CallError::text(limit_err));
                }
                Err((e, bytes))
                    if retried < RETRIES && retryable_transport(&e, started.elapsed()) =>
                {
                    record_relay_http_attempt(
                        path,
                        retried + 1,
                        Some(status.as_u16()),
                        raw.len(),
                        bytes,
                    );
                    tokio::time::sleep(retry_wait(retried)).await;
                    retried += 1;
                    continue;
                }
                Err((e, bytes)) => {
                    record_relay_http_attempt(
                        path,
                        retried + 1,
                        Some(status.as_u16()),
                        raw.len(),
                        bytes,
                    );
                    return Err(CallError::text(format!(
                        "relay response body: {}",
                        crate::log_sync::blob_transfer::describe(e, &url)
                    )));
                }
            };
            record_relay_http_attempt(
                path,
                retried + 1,
                Some(status.as_u16()),
                raw.len(),
                response_body_bytes,
            );
            if status.is_success() {
                let answer = serde_json::from_str::<E::Answer>(&text).map_err(|error| {
                    CallError::text(if error.is_data() {
                        format!("relay {path} returned an invalid answer")
                    } else {
                        "relay response is not JSON".to_owned()
                    })
                })?;
                return Ok((answer, retried > 0));
            }
            let answer = serde_json::from_str::<ErrorAnswer>(&text).ok();
            if retried < RETRIES && is_transient(status.as_u16(), answer.as_ref()) {
                tokio::time::sleep(retry_wait(retried)).await;
                retried += 1;
                continue;
            }
            return Err(self.refusal_error(database_id, path, status, &text, answer));
        }
    }

    fn refusal_error(
        &self,
        database_id: &str,
        path: &str,
        status: reqwest::StatusCode,
        text: &str,
        answer: Option<ErrorAnswer>,
    ) -> CallError {
        let mut refusal = CallError {
            message: format!("relay {path} HTTP {status}: {text}"),
            status: Some(status.as_u16()),
            answer,
        };
        if let Some(upgrade) = refusal
            .refusal(426)
            .filter(|a| a.code == ErrorCode::UpgradeRequired)
        {
            let minimum = upgrade
                .minimum_version
                .map(|v| format!(" (minimum protocol {v})"))
                .unwrap_or_default();
            refusal.message = format!("Upgrade LastDB to resume sync. Relay {path} returned HTTP 426 upgrade_required{minimum}.");
            self.upgrades
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(database_id.to_owned(), refusal.message.clone());
        } else if is_permanent_refusal(status.as_u16(), refusal.answer.as_ref()) {
            self.permanent
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(database_id.to_owned(), status.as_u16());
        }
        refusal
    }
}

fn is_permanent_refusal(status: u16, answer: Option<&ErrorAnswer>) -> bool {
    // A concurrent `blob.drop` can remove an unnamed blob between upload and `log.append`;
    // re-uploading and retrying recovers immediately rather than tripping permanent backoff.
    if status == 404
        && answer.is_some_and(|answer| {
            answer.code == ErrorCode::NotFound
                && matches!(
                    answer.field.as_str(),
                    relay_protocol::error_fields::ENTRIES_FILE
                        | relay_protocol::error_fields::SEGMENT_SHA256
                )
        })
    {
        return false;
    }
    matches!(status, 400 | 401 | 403 | 404 | 409 | 422)
        || (status == 429 && !is_transient(status, answer))
}

async fn read_bounded_text(
    mut resp: reqwest::Response,
    path: &str,
) -> Result<Result<(String, usize), (String, usize)>, (reqwest::Error, usize)> {
    let mut buf = Vec::new();
    loop {
        let chunk = match resp.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(error) => return Err((error, buf.len())),
        };
        if buf.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            let bytes = buf.len().saturating_add(chunk.len());
            return Ok(Err((
                format!("relay {path} response exceeded {MAX_RESPONSE_BYTES} bytes"),
                bytes,
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    let bytes = buf.len();
    match String::from_utf8(buf) {
        Ok(text) => Ok(Ok((text, bytes))),
        Err(_) => Ok(Err(("relay response is not UTF-8".into(), bytes))),
    }
}

fn retryable_transport(error: &reqwest::Error, elapsed: Duration) -> bool {
    !error.is_timeout()
        && elapsed < FAST_TRANSPORT_LIMIT
        && (error.is_connect() || error.is_request() || error.is_body())
}

/// Whether the same request can succeed a moment later: a gateway failure (502, 503, 504), or a
/// relay error answer that [`ErrorAnswer::is_transient`] calls transient with the status of its
/// code (`unavailable` 500, `rate_limited` 429 with a provider or failed-read field). A quota or
/// payment refusal is a 429 too, and it is final.
fn is_transient(status: u16, answer: Option<&ErrorAnswer>) -> bool {
    matches!(status, 502..=504)
        || answer.is_some_and(|answer| answer.code.status() == status && answer.is_transient())
}

/// The wait before retry number `retried` (0 first): 250 ms, doubled each time, cut to between
/// half and all of it.
fn retry_wait(retried: u32) -> Duration {
    use rand::Rng;
    let full = RETRY_BASE * 2u32.pow(retried);
    let low = full / 2;
    rand::thread_rng().gen_range(low..=full)
}

fn sign_headers(
    key: &SigningKey,
    node_key_hex: &str,
    device_id: &str,
    database_id: &str,
    path: &str,
    body: &[u8],
) -> [(&'static str, String); 8] {
    let issued_at_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let nonce = hex_lower(&rand_32());
    sign_request_headers(
        key,
        &SignInput {
            node_key: node_key_hex,
            device_id,
            database_id,
            path,
            body,
            issued_at_secs,
            nonce: &nonce,
        },
    )
}

fn rand_32() -> [u8; 32] {
    use rand::RngCore;
    let mut out = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut out);
    out
}

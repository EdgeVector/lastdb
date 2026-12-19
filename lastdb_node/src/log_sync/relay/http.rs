//! Request signing, bounded response reading, and retry classification for [`super::RelayClient`].

mod refusal;

use refusal::is_permanent_refusal;
use std::time::{Duration, Instant};

use super::http_metrics::record_attempt;

use app_identity_crypto::{hex_lower, SigningKey};
use relay_protocol::{
    sign_request_headers, Endpoint, ErrorAnswer, ErrorCode, LogRead, LogReadRequest, SignInput,
};

use super::RelayClient;

/// Bounded retries with 250/500/1000 ms jittered waits (at most 1.75 s total).
const RETRIES: u32 = 3;
const RETRY_BASE: Duration = Duration::from_millis(250);
const FAST_TRANSPORT_LIMIT: Duration = Duration::from_secs(5);
/// Maximum JSON response payload read from the relay routes (the contract's read cap).
const MAX_RESPONSE_BYTES: usize = relay_protocol::MAX_ANSWER_BYTES;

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
            signer: Some(self.signer_hex.clone()),
            stream: Some(self.stream.clone()),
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
        self.call_with_placement::<E>(request, None).await
    }

    pub(in crate::log_sync) async fn call_with_placement<E: Endpoint>(
        &self,
        request: &E::Request,
        placement: Option<(&'static str, &'static str)>,
    ) -> Result<(E::Answer, bool), CallError> {
        self.call_at::<E>(request, E::ROUTE.path(), placement).await
    }

    /// Sign the request for the actual path used, including the hosted log upload route.
    pub(in crate::log_sync) async fn call_at<E: Endpoint>(
        &self,
        request: &E::Request,
        path: &'static str,
        placement: Option<(&'static str, &'static str)>,
    ) -> Result<(E::Answer, bool), CallError> {
        self.call_with_discovery::<E>(request, path, placement)
            .await
            .map(|(answer, retried, _)| (answer, retried))
    }

    /// Only an opted-in, successful stream listing can provide the private URL.
    pub(super) async fn call_with_discovery<E: Endpoint>(
        &self,
        request: &E::Request,
        path: &'static str,
        placement: Option<(&'static str, &'static str)>,
    ) -> Result<(E::Answer, bool, Option<reqwest::header::HeaderValue>), CallError> {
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
                &self.signer_hex,
                &self.host,
                database_id,
                path,
                &raw,
            );
            let mut req = self.http.post(&url).body(raw.clone());
            if let Some((name, value)) = placement {
                req = req.header(name, value);
            }
            for (name, value) in headers {
                req = req.header(name, value);
            }
            let started = Instant::now();
            let resp = match req.send().await {
                Ok(resp) => resp,
                Err(e) if retried < RETRIES && retryable_transport(&e, started.elapsed()) => {
                    record_attempt(path, retried + 1, None, raw.len(), 0);
                    tokio::time::sleep(retry_wait(retried)).await;
                    retried += 1;
                    continue;
                }
                Err(e) => {
                    record_attempt(path, retried + 1, None, raw.len(), 0);
                    return Err(CallError::text(format!(
                        "relay request failed: {}",
                        crate::log_sync::blob_transfer::describe(e, &url)
                    )));
                }
            };
            let status = resp.status();
            let discovery = if placement == Some(relay_protocol::discovery::REQUEST) {
                resp.headers().get(relay_protocol::discovery::URL).cloned()
            } else {
                None
            };
            let text = match read_bounded_text(resp, path, retried + 1, raw.len(), status.as_u16())
                .await
            {
                Ok(text) => text,
                Err(
                    RelayBodyReadError::TooLarge(message) | RelayBodyReadError::Invalid(message),
                ) => {
                    return Err(CallError::text(message));
                }
                Err(RelayBodyReadError::Transport(e))
                    if retried < RETRIES && retryable_transport(&e, started.elapsed()) =>
                {
                    tokio::time::sleep(retry_wait(retried)).await;
                    retried += 1;
                    continue;
                }
                Err(RelayBodyReadError::Transport(e)) => {
                    return Err(CallError::text(format!(
                        "relay response body: {}",
                        crate::log_sync::blob_transfer::describe(e, &url)
                    )));
                }
            };
            if status.as_u16() == relay_protocol::SUCCESS_STATUS {
                let answer = decode_success::<E>(&text, path)?;
                return Ok((answer, retried > 0, discovery));
            }
            if matches!(status.as_u16(), 401 | 403 | 426) {
                self.forget_discovery(database_id);
            }
            let answer = refusal::decode(E::ROUTE, status.as_u16(), &text)?;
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
        // Preserve the typed refusal and normal retry schedule, including for a
        // snapshot upload that reports this message directly to the caller.
        if refusal
            .answer
            .as_ref()
            .is_some_and(ErrorAnswer::is_payment_failed)
        {
            refusal.message = crate::cloud::PAYMENT_FAILED_MESSAGE.to_owned();
        }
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

fn decode_success<E: Endpoint>(text: &str, path: &str) -> Result<E::Answer, CallError> {
    serde_json::from_str(text).map_err(|error| {
        if error.is_data() {
            CallError::text(format!("relay {path} returned an invalid answer"))
        } else {
            CallError::text("relay response is not JSON")
        }
    })
}

enum RelayBodyReadError {
    TooLarge(String),
    Invalid(String),
    Transport(reqwest::Error),
}

async fn read_bounded_text(
    mut resp: reqwest::Response,
    path: &str,
    attempt: u32,
    request_body_bytes: usize,
    status: u16,
) -> Result<String, RelayBodyReadError> {
    let mut buf = Vec::new();
    loop {
        let chunk = match resp.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(error) => {
                record_attempt(path, attempt, Some(status), request_body_bytes, buf.len());
                return Err(RelayBodyReadError::Transport(error));
            }
        };
        if buf.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            let bytes = buf.len().saturating_add(chunk.len());
            record_attempt(path, attempt, Some(status), request_body_bytes, bytes);
            return Err(RelayBodyReadError::TooLarge(format!(
                "relay {path} response exceeded {MAX_RESPONSE_BYTES} bytes"
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    let bytes = buf.len();
    if let Ok(text) = String::from_utf8(buf) {
        record_attempt(path, attempt, Some(status), request_body_bytes, bytes);
        Ok(text)
    } else {
        record_attempt(path, attempt, Some(status), request_body_bytes, bytes);
        Err(RelayBodyReadError::Invalid(
            "relay response is not UTF-8".into(),
        ))
    }
}

fn retryable_transport(error: &reqwest::Error, elapsed: Duration) -> bool {
    !error.is_timeout()
        && elapsed < FAST_TRANSPORT_LIMIT
        && (error.is_connect() || error.is_request() || error.is_body())
}

/// Whether the same request can succeed a moment later: a gateway failure (502, 503, 504), or a
/// relay error answer that [`ErrorAnswer::is_transient`] calls transient with the status of its
/// code (`unavailable` 500, `rate_limited` 429 with a provider or failed-read field). Quota (429)
/// and payment (403) refusals end this attempt and use the normal sync backoff.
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

pub(in crate::log_sync) fn sign_headers(
    key: &SigningKey,
    signer: &str,
    host: &str,
    database_id: &str,
    path: &str,
    body: &[u8],
) -> [(&'static str, String); 7] {
    let issued_at_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let nonce = hex_lower(&rand_32());
    sign_request_headers(
        key,
        &SignInput {
            signer,
            host,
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

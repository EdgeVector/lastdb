//! Request signing, bounded response reading, and retry classification for [`super::RelayClient`].

mod refusal;
mod signing;

pub(in crate::log_sync) use signing::sign_headers;

use std::time::{Duration, Instant};

use super::http_metrics::record_attempt;

use relay_protocol::{Endpoint, ErrorAnswer, ErrorCode};

use super::{CallError, RelayClient};
use crate::log_sync::direct_r2::texts::{RELAY_BODY, RELAY_REQUEST};

/// Bounded retries with 250/500/1000 ms jittered waits (at most 1.75 s total).
const RETRIES: u32 = 3;
const RETRY_BASE: Duration = Duration::from_millis(250);
const FAST_TRANSPORT_LIMIT: Duration = Duration::from_secs(5);
/// Maximum JSON response payload read from the relay routes (the contract's read cap).
const MAX_RESPONSE_BYTES: usize = relay_protocol::MAX_ANSWER_BYTES;

impl RelayClient {
    /// Send `request` to the route of `E` and parse its 200 answer.
    pub(in crate::log_sync) async fn call<E: Endpoint>(
        &self,
        request: &E::Request,
    ) -> Result<E::Answer, CallError> {
        self.call_tracked::<E>(request)
            .await
            .map(|(answer, _)| answer)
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
        placement: Option<(&'static str, &str)>,
    ) -> Result<(E::Answer, bool), CallError> {
        self.call_at::<E>(request, E::ROUTE.path(), placement).await
    }

    /// Sign the request for the actual path used, including the hosted log upload route.
    pub(in crate::log_sync) async fn call_at<E: Endpoint>(
        &self,
        request: &E::Request,
        path: &'static str,
        placement: Option<(&'static str, &str)>,
    ) -> Result<(E::Answer, bool), CallError> {
        let database_id = E::database_id(request);
        let raw =
            serde_json::to_vec(request).map_err(|_| CallError::text("cannot encode relay body"))?;
        let url = format!("{}{path}", self.base);
        let mut retried = 0;
        loop {
            self.require_enabled()?;
            // Every try needs a fresh signature because refusal consumes the nonce.
            let headers = signing::with_file(
                &self.signing_key,
                &self.signer_hex,
                &self.host,
                database_id,
                path,
                &raw,
                match placement {
                    Some((relay_protocol::headers::FILE_NAME, name)) => Some(name),
                    _ => None,
                },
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
                    return Err(CallError::transport(format!(
                        "{RELAY_REQUEST}: {}",
                        crate::log_sync::blob_transfer::describe(e, &url)
                    )));
                }
            };
            let status = resp.status();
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
                    return Err(CallError::transport(format!(
                        "{RELAY_BODY}: {}",
                        crate::log_sync::blob_transfer::describe(e, &url)
                    )));
                }
            };
            if status.as_u16() == relay_protocol::SUCCESS_STATUS {
                let answer = decode_success::<E>(&text, path)?;
                return Ok((answer, retried > 0));
            }
            let answer = refusal::decode(E::ROUTE, status.as_u16(), &text)?;
            if retried < RETRIES && is_transient(status.as_u16(), answer.as_ref()) {
                tokio::time::sleep(retry_wait(retried)).await;
                retried += 1;
                continue;
            }
            return Err(refusal_error(path, status, &text, answer));
        }
    }

    fn require_enabled(&self) -> Result<(), CallError> {
        if self.usage.as_ref().is_some_and(|home| !home.sync_enabled()) {
            return Err(CallError::text("cloud sync is off"));
        }
        Ok(())
    }
}

fn refusal_error(
    path: &str,
    status: reqwest::StatusCode,
    text: &str,
    answer: Option<ErrorAnswer>,
) -> CallError {
    let mut refusal = CallError {
        message: format!("relay {path} HTTP {status}: {text}"),
        status: Some(status.as_u16()),
        answer,
        transport: false,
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
    }
    refusal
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
pub(in crate::log_sync) fn is_transient(status: u16, answer: Option<&ErrorAnswer>) -> bool {
    matches!(status, 502..=504)
        || answer.is_some_and(|answer| answer.code.status() == status && answer.is_transient())
}

/// The wait before retry number `retried` (0 first): 250 ms, doubled each time, cut to between
/// half and all of it.
pub(in crate::log_sync) fn retry_wait(retried: u32) -> Duration {
    use rand::Rng;
    let full = RETRY_BASE * 2u32.pow(retried);
    let low = full / 2;
    rand::thread_rng().gen_range(low..=full)
}

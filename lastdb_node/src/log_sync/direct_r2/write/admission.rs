//! Signed, bounded requests to the DEV admission origin.

use super::{endpoint, Admission};
use crate::log_sync::direct_r2::texts;
use crate::log_sync::relay::{is_transient, retry_wait, sign_headers};
use app_identity_crypto::{hex_lower, SigningKey};
use cloud_log_storage::{
    legacy_proof::{WRITE_BEGIN_PATH, WRITE_COMMIT_PATH},
    CLOUD_LOG_PUT_PATH,
};
use relay_protocol::{ErrorAnswer, ErrorCode};
use reqwest::StatusCode;
use serde::{de::DeserializeOwned, Serialize};
use std::time::Duration;

/// Uploads that go up together change the same account row, so the service refuses some of
/// them for a moment.
const RETRIES: u32 = 6;

/// An admission call that failed: printable text, HTTP status, and the service answer.
#[derive(Clone, Debug)]
pub(in crate::log_sync) struct AdmissionError {
    pub(in crate::log_sync) message: String,
    pub(in crate::log_sync) status: Option<u16>,
    pub(in crate::log_sync) answer: Option<ErrorAnswer>,
}

impl AdmissionError {
    pub(in crate::log_sync) fn text(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            status: None,
            answer: None,
        }
    }

    /// True when the admission origin answered a 4xx refusal.
    pub(in crate::log_sync) fn is_client_refusal(&self) -> bool {
        self.status
            .is_some_and(|status| (400..500).contains(&status))
    }

    pub(in crate::log_sync) fn is_payment(&self) -> bool {
        self.answer.as_ref().is_some_and(|answer| {
            answer.code == ErrorCode::PaymentRequired || answer.is_payment_failed()
        }) || crate::host::cloud_sync::is_payment_refusal(&self.message)
    }

    pub(in crate::log_sync) fn is_retired(&self) -> bool {
        self.answer
            .as_ref()
            .is_some_and(|answer| answer.code == ErrorCode::Forbidden && answer.field == "retired")
            || crate::log_sync::personal::is_retired(&self.message)
    }

    /// True when the relay refused a write because the database moved to a newer prefix.
    pub(in crate::log_sync) fn is_prefix_rotated(&self) -> bool {
        self.answer.as_ref().is_some_and(|answer| {
            answer.code == ErrorCode::Conflict
                && answer.field == cloud_log_storage::PREFIX_ROTATED_FIELD
        })
    }

    /// True when the relay refused access (HTTP 403, e.g. expired or missing read grant).
    pub(in crate::log_sync) fn is_forbidden(&self) -> bool {
        self.status == Some(403)
    }
}

impl From<AdmissionError> for String {
    fn from(error: AdmissionError) -> Self {
        error.message
    }
}

impl From<String> for AdmissionError {
    fn from(message: String) -> Self {
        Self::text(message)
    }
}

impl From<&str> for AdmissionError {
    fn from(message: &str) -> Self {
        Self::text(message)
    }
}

impl std::fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl PartialEq<&str> for AdmissionError {
    fn eq(&self, other: &&str) -> bool {
        self.message == *other
    }
}

impl Admission {
    pub(super) fn new(relay: &str, signing_key: SigningKey) -> Result<Self, String> {
        let relay = endpoint(relay)?;
        if relay.path() != "/" {
            return Err("direct R2 requires an admission origin".into());
        }
        let relay_host = relay_protocol::request_host(relay.as_str())
            .ok_or("direct R2 admission origin has no signing host")?;
        let signer = hex_lower(&signing_key.verifying_key().to_bytes());
        // trace-egress: public — signed node requests to the configured LastDB admission origin.
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "cannot build direct R2 admission client")?;
        Ok(Self {
            relay,
            relay_host,
            signing_key,
            signer,
            http,
        })
    }

    pub(super) async fn call<T: Serialize, A: DeserializeOwned>(
        &self,
        path: &str,
        scope: &str,
        payload: &T,
        confirmation: bool,
    ) -> Result<A, AdmissionError> {
        self.ask(path, scope, payload, confirmation, None)
            .await?
            .map(|(answer, _)| answer)
            .ok_or_else(|| AdmissionError::text("direct R2 admission gave no answer"))
    }

    /// As [`Self::call`], with the time of the service in milliseconds if the answer has one.
    pub(super) async fn call_dated<T: Serialize, A: DeserializeOwned>(
        &self,
        path: &str,
        scope: &str,
        payload: &T,
    ) -> Result<(A, Option<u64>), AdmissionError> {
        self.ask(path, scope, payload, false, None)
            .await?
            .ok_or_else(|| AdmissionError::text("direct R2 admission gave no answer"))
    }

    /// As [`Self::call`], with `None` for an answer of status `expected`.
    pub(super) async fn call_unless<T: Serialize, A: DeserializeOwned>(
        &self,
        path: &str,
        scope: &str,
        payload: &T,
        expected: StatusCode,
    ) -> Result<Option<A>, AdmissionError> {
        let answer = self
            .ask(path, scope, payload, false, Some(expected))
            .await?;
        Ok(answer.map(|(answer, _)| answer))
    }

    async fn ask<T: Serialize, A: DeserializeOwned>(
        &self,
        path: &str,
        scope: &str,
        payload: &T,
        confirmation: bool,
        expected: Option<StatusCode>,
    ) -> Result<Option<(A, Option<u64>)>, AdmissionError> {
        let raw = serde_json::to_vec(payload)
            .map_err(|_| AdmissionError::text("cannot encode direct R2 admission"))?;
        let mut retried = 0;
        loop {
            let (status, date, body) = self.send(path, scope, &raw, confirmation).await?;
            if status == StatusCode::OK {
                return serde_json::from_slice(&body)
                    .map(|answer| Some((answer, date)))
                    .map_err(|_| AdmissionError::text("invalid direct R2 admission answer"));
            }
            let answer = serde_json::from_slice::<ErrorAnswer>(&body).ok();
            if retried == RETRIES || !is_transient(status.as_u16(), answer.as_ref()) {
                if expected == Some(status) {
                    return Ok(None);
                }
                return Err(refused(status, answer));
            }
            tokio::time::sleep(retry_wait(retried)).await;
            retried += 1;
        }
    }

    /// Send one signed request. Each try signs again, with a fresh nonce.
    async fn send(
        &self,
        path: &str,
        scope: &str,
        raw: &[u8],
        confirmation: bool,
    ) -> Result<(StatusCode, Option<u64>, Vec<u8>), AdmissionError> {
        let headers = sign_headers(
            &self.signing_key,
            &self.signer,
            &self.relay_host,
            scope,
            path,
            raw,
        );
        let mut url = self.relay.clone();
        url.set_path(path);
        // trace-egress: public — signed route on the explicitly configured LastDB admission origin.
        let mut request = self.http.post(url).body(raw.to_vec());
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if confirmation || path == WRITE_COMMIT_PATH {
            super::super::metrics::record(super::super::metrics::Event::Commit);
        } else if path == WRITE_BEGIN_PATH || path == CLOUD_LOG_PUT_PATH {
            super::super::metrics::record(super::super::metrics::Event::Begin);
        }
        let mut response = request
            .send()
            .await
            .map_err(|_| AdmissionError::text(texts::NO_ADMISSION))?;
        let status = response.status();
        let date = date_ms(response.headers());
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| AdmissionError::text(texts::NO_REPLY))?
        {
            if body.len().saturating_add(chunk.len()) > relay_protocol::MAX_ANSWER_BYTES {
                return Err(AdmissionError::text(
                    "direct R2 admission answer exceeded its size limit",
                ));
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, date, body))
    }
}

/// The `Date` of an answer in milliseconds. A browser does not show it to the page.
fn date_ms(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let text = headers.get(reqwest::header::DATE)?.to_str().ok()?;
    let at = chrono::DateTime::parse_from_rfc2822(text).ok()?;
    u64::try_from(at.timestamp_millis()).ok()
}

fn refused(status: StatusCode, answer: Option<ErrorAnswer>) -> AdmissionError {
    let message = match answer.as_ref() {
        Some(answer) if status == StatusCode::FORBIDDEN && answer.is_payment_failed() => {
            crate::cloud::PAYMENT_FAILED_MESSAGE.into()
        }
        Some(answer)
            if status == StatusCode::FORBIDDEN && answer.code == ErrorCode::PaymentRequired =>
        {
            crate::cloud::PAYMENT_REQUIRED_MESSAGE.into()
        }
        Some(answer) if status == StatusCode::TOO_MANY_REQUESTS => {
            format!(
                "direct R2 admission returned HTTP {status}: {}",
                answer.field
            )
        }
        _ => format!("direct R2 admission returned HTTP {status}"),
    };
    AdmissionError {
        message,
        status: Some(status.as_u16()),
        answer,
    }
}

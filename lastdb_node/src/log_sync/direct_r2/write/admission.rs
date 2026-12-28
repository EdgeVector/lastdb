//! Signed, bounded requests to the DEV admission origin.

use super::{endpoint, Admission};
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
    ) -> Result<A, String> {
        self.ask(path, scope, payload, confirmation, None)
            .await?
            .ok_or_else(|| "direct R2 admission gave no answer".into())
    }

    /// As [`Self::call`], with `None` for an answer of status `expected`.
    pub(super) async fn call_unless<T: Serialize, A: DeserializeOwned>(
        &self,
        path: &str,
        scope: &str,
        payload: &T,
        expected: StatusCode,
    ) -> Result<Option<A>, String> {
        self.ask(path, scope, payload, false, Some(expected)).await
    }

    async fn ask<T: Serialize, A: DeserializeOwned>(
        &self,
        path: &str,
        scope: &str,
        payload: &T,
        confirmation: bool,
        expected: Option<StatusCode>,
    ) -> Result<Option<A>, String> {
        let raw = serde_json::to_vec(payload).map_err(|_| "cannot encode direct R2 admission")?;
        let mut retried = 0;
        loop {
            let (status, body) = self.send(path, scope, &raw, confirmation).await?;
            if status == StatusCode::OK {
                return serde_json::from_slice(&body)
                    .map(Some)
                    .map_err(|_| "invalid direct R2 admission answer".into());
            }
            let answer = serde_json::from_slice::<ErrorAnswer>(&body).ok();
            if retried == RETRIES || !is_transient(status.as_u16(), answer.as_ref()) {
                if expected == Some(status) {
                    return Ok(None);
                }
                return Err(refused(status, answer.as_ref()));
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
    ) -> Result<(StatusCode, Vec<u8>), String> {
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
            .map_err(|_| "direct R2 admission unavailable")?;
        let status = response.status();
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "cannot read direct R2 admission reply")?
        {
            if body.len().saturating_add(chunk.len()) > relay_protocol::MAX_ANSWER_BYTES {
                return Err("direct R2 admission answer exceeded its size limit".into());
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, body))
    }
}

fn refused(status: StatusCode, answer: Option<&ErrorAnswer>) -> String {
    match answer {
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
    }
}

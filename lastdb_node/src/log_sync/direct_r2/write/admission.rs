//! Signed, bounded requests to the DEV admission origin.

use super::{endpoint, Admission};
use crate::log_sync::relay::sign_headers;
use app_identity_crypto::{hex_lower, SigningKey};
use cloud_log_storage::{
    legacy_proof::{WRITE_BEGIN_PATH, WRITE_COMMIT_PATH},
    CLOUD_LOG_PUT_PATH,
};
use reqwest::StatusCode;
use serde::{de::DeserializeOwned, Serialize};
use std::time::Duration;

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
        let raw = serde_json::to_vec(payload).map_err(|_| "cannot encode direct R2 admission")?;
        let headers = sign_headers(
            &self.signing_key,
            &self.signer,
            &self.relay_host,
            scope,
            path,
            &raw,
        );
        let mut url = self.relay.clone();
        url.set_path(path);
        // trace-egress: public — signed route on the explicitly configured LastDB admission origin.
        let mut request = self.http.post(url).body(raw);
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
        if !matches!(status, StatusCode::OK | StatusCode::FORBIDDEN) {
            return Err(format!("direct R2 admission returned HTTP {status}"));
        }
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
        if status == StatusCode::FORBIDDEN {
            if let Ok(answer) = serde_json::from_slice::<relay_protocol::ErrorAnswer>(&body) {
                if answer.is_payment_failed() {
                    return Err(crate::cloud::PAYMENT_FAILED_MESSAGE.into());
                }
                if answer.code == relay_protocol::ErrorCode::PaymentRequired {
                    return Err(crate::cloud::PAYMENT_REQUIRED_MESSAGE.into());
                }
            }
            return Err(format!("direct R2 admission returned HTTP {status}"));
        }
        serde_json::from_slice(&body).map_err(|_| "invalid direct R2 admission answer".into())
    }
}

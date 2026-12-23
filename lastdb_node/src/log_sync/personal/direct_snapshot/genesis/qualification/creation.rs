//! Prepare one signed request for the protected private bootstrap. No HTTP.
use super::super::OwnedDatabase;
use super::{hex_lower, persist_new, runner_scope, DevGenesisJournal, Host, SnapshotScope};
use crate::log_sync::relay::sign_headers;
use app_identity_crypto::SigningKey;
use relay_protocol::{LogAppendRequest, Route};
use sha2::{Digest, Sha256};
use std::path::Path;
use zeroize::Zeroizing;

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct CreationEvent {
    raw_path: &'static str,
    request_context: RequestContext,
    headers: std::collections::BTreeMap<&'static str, String>,
    body: String,
    #[serde(rename = "isBase64Encoded")]
    is_base64_encoded: bool,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct RequestContext {
    domain_name: String,
    http: HttpMethod,
}

#[derive(serde::Serialize)]
struct HttpMethod {
    method: &'static str,
}

impl DevGenesisJournal {
    pub(super) async fn verified_creation(
        &self,
        host: &Host,
        scope: &SnapshotScope<'_>,
    ) -> Result<mutation_log::SignedEntry, String> {
        let owned = OwnedDatabase {
            database_id: self.database_id.clone(),
            creation_id: self.creation_id.clone(),
        };
        let store = host
            .default_store()
            .map_err(|_| "missing fixture database")?;
        scope.verify_staged_creation(&owned, &store).await
    }

    /// Sign only the approved disposable creation for private alias invocation.
    /// The protected executor owns invocation and response verification.
    ///
    /// # Errors
    /// Refuses scope drift, an invalid native creation or an existing request.
    pub async fn prepare_creation(root: &Path) -> Result<(), String> {
        let runner = runner_scope(root)?;
        let journal = Self::load(&root.join("direct-r2-genesis.json"))?.ok_or("missing genesis")?;
        let host = Host::boot_for_restore(root).await?;
        let result = journal
            .sign_creation(root, &host, runner.relay, &runner.digest)
            .await;
        host.shutdown_databases().await?;
        result
    }

    pub(super) async fn sign_creation(
        &self,
        root: &Path,
        host: &Host,
        relay: &str,
        approved: &str,
    ) -> Result<(), String> {
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let scope = SnapshotScope::from_seed(&seed);
        let binding = self.binding(&scope);
        let bytes = serde_json::to_vec(&binding).map_err(|_| "invalid fixture scope")?;
        if hex_lower(&Sha256::digest(bytes)) != approved
            || host.owned.default_id() != self.database_id
            || scope.locator != self.owner
        {
            return Err("unapproved creation scope".into());
        }
        let creation = self.verified_creation(host, &scope).await?;
        let request = LogAppendRequest::entries(self.database_id.clone(), vec![creation]);
        let body = serde_json::to_string(&request).map_err(|_| "cannot encode creation")?;
        if body.len() > 16_384 {
            return Err("creation exceeds the private bootstrap limit".into());
        }
        let domain = relay_protocol::request_host(relay).ok_or("invalid admission host")?;
        let path = Route::LogAppend.path();
        let headers = sign_headers(
            &SigningKey::from_bytes(&seed),
            &binding.signer,
            &domain,
            &self.database_id,
            path,
            body.as_bytes(),
        )
        .into_iter()
        .collect();
        let event = CreationEvent {
            raw_path: path,
            request_context: RequestContext {
                domain_name: domain,
                http: HttpMethod { method: "POST" },
            },
            headers,
            body,
            is_base64_encoded: false,
        };
        let file = root.join("direct-r2-creation-request.json");
        let nonce = hex_lower(&rand::random::<[u8; 32]>());
        if !persist_new(&file, &nonce, &event)? {
            return Err("private creation request already exists".into());
        }
        Ok(())
    }
}

//! Durable retry identities for ordinary publisher grants, committed with their entry.

use fold_db::fold_db_core::mutation_manager::LogRow;
use lastdb_api::DatabasesGrantReply;
use mutation_log::{entry_hash, SignedEntry};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    chain_author,
    chain_error::{require_enrolled, ChainError},
    chain_grant, chain_read,
};
use crate::host::Host;

pub(super) const PREFIX: &str = "operation/grant/";

pub(super) struct Marker {
    key: String,
    request_hash: String,
    database: String,
    user_hash: String,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    request_hash: String,
    reply: DatabasesGrantReply,
}

impl Marker {
    pub(super) fn rows(&self, entry: &SignedEntry) -> Result<Vec<LogRow>, ChainError> {
        let SignedEntry::Grant { body, .. } = entry else {
            return Err(ChainError::Unconfirmed);
        };
        let head = entry.header();
        let reply = DatabasesGrantReply {
            ok: true,
            user_hash: self.user_hash.clone(),
            database_id: self.database.clone(),
            entry_hash: entry_hash(entry)
                .map_err(|_| ChainError::Unconfirmed)?
                .to_hex(),
            writer_seq: head.writer_seq,
            role: chain_read::api_role(body.role),
            until_ms: body.until_ms,
            period_ms: body.until_ms.saturating_sub(head.authored_at_ms),
            renew_until_ms: body.renew_until_ms,
            status: None,
        };
        let value = serde_json::to_vec(&Stored {
            request_hash: self.request_hash.clone(),
            reply,
        })
        .map_err(|_| ChainError::Unconfirmed)?;
        Ok(vec![LogRow {
            key: self.key.clone(),
            value: Some(value),
        }])
    }
}

fn operation_key(scope: &str) -> String {
    let key_hash = Sha256::digest(scope);
    format!("{PREFIX}{}", app_identity_crypto::hex_lower(&key_hash))
}

async fn lookup_stored(
    target: &chain_author::OwnedTarget,
    primary_key: &str,
    app: Option<&str>,
    operation: &str,
) -> Result<Option<Stored>, ChainError> {
    let manager = target.store.mutation_manager();
    if let Some(bytes) = manager
        .signed_log_row(primary_key)
        .await
        .map_err(|_| ChainError::Unconfirmed)?
    {
        return serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| ChainError::Unconfirmed);
    }
    // Preserve recognition of non-colliding `{app}\0{operation}` retry identities committed
    // before the `app:` prefix was introduced, while keeping `app == Some("owner")` isolated
    // from owner-socket `"owner\0{operation}"` markers.
    if let Some(id) = app.filter(|id| *id != "owner") {
        let legacy_key = operation_key(&format!("{id}\0{operation}"));
        if let Some(bytes) = manager
            .signed_log_row(&legacy_key)
            .await
            .map_err(|_| ChainError::Unconfirmed)?
        {
            return serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|_| ChainError::Unconfirmed);
        }
    }
    Ok(None)
}

pub(crate) async fn grant(
    host: &Host,
    selector: &str,
    request: chain_grant::GrantRequest,
    user_hash: String,
    operation: &str,
    app: Option<&str>,
) -> Result<DatabasesGrantReply, ChainError> {
    if operation.is_empty()
        || operation.len() > 128
        || !operation.bytes().all(|c| c.is_ascii_graphic())
    {
        return Err(ChainError::Invalid("invalid Idempotency-Key"));
    }
    let signing = chain_grant::lock_signing().await;
    let id = chain_read::database_id(host, selector)?;
    chain_author::may_sign(host, &id)?;
    require_enrolled(host, &id)?;
    let target = chain_author::owned_target(host, &id)?;
    let params = serde_json::json!({"grantee":request.grantee,"role":request.role,
        "until_ms":request.until_ms,"period_ms":request.period_ms,"renew_until_ms":request.renew_until_ms});
    let encoded = serde_json::to_vec(&params).map_err(|_| ChainError::Unconfirmed)?;
    let request_hash = app_identity_crypto::hex_lower(&Sha256::digest(encoded));
    let scope = match app {
        Some(id) => format!("app:{id}\0{operation}"),
        None => format!("owner\0{operation}"),
    };
    let key = operation_key(&scope);
    if let Some(stored) = lookup_stored(&target, &key, app, operation).await? {
        if stored.request_hash != request_hash {
            return Err(ChainError::Conflict(
                "Idempotency-Key was used with different grant parameters",
            ));
        }
        super::wake::wake_retry_database(&id);
        return Ok(stored.reply);
    }
    let now = chain_grant::now_ms();
    if request
        .until_ms
        .is_some_and(|end| end <= now || end > now.saturating_add(request.period_ms))
        || request.renew_until_ms.is_some_and(|end| end <= now)
    {
        return Err(ChainError::Invalid(
            "grant deadlines must be in the future and within period_ms",
        ));
    }
    let marker = Marker {
        key,
        request_hash,
        database: id,
        user_hash: user_hash.clone(),
    };
    chain_grant::grant_locked(host, selector, request, user_hash, Some(marker), &signing).await
}

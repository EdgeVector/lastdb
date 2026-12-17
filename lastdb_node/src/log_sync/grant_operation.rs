//! Durable retry identities for ordinary owner grants, committed with their entry.

use disk_format::dto_share::{GrantOperationGrantRow, GrantOperationRow, GrantRoleRow};
use fold_db::fold_db_core::mutation_manager::LogRow;
use lastdb_api::DatabasesGrantReply;
use mutation_log::SignedEntry;
use sha2::{Digest, Sha256};

use super::{
    chain_author,
    chain_error::{require_enrolled, ChainError},
    chain_grant, chain_read,
};
use crate::host::Host;

pub(super) const PREFIX: &str = disk_format::kv::SIGNED_LOG_GRANT_OPERATION_PREFIX;

pub(super) struct Marker {
    key: String,
    request_hash: String,
    database: String,
    user_hash: String,
}

const fn role_to_row(role: mutation_log::Role) -> GrantRoleRow {
    match role {
        mutation_log::Role::Read => GrantRoleRow::Read,
        mutation_log::Role::Submit => GrantRoleRow::Submit,
        mutation_log::Role::Write => GrantRoleRow::Write,
    }
}

/// The reply a retry of the request gets: the one the first call got.
fn reply_from_row(grant: GrantOperationGrantRow) -> Result<DatabasesGrantReply, ChainError> {
    Ok(DatabasesGrantReply {
        database: grant.database_id,
        entry_id: grant.entry_id,
        seq: grant.seq,
        role: match grant.role {
            GrantRoleRow::Read => lastdb_api::Role::Read,
            GrantRoleRow::Submit => lastdb_api::Role::Submit,
            GrantRoleRow::Write => lastdb_api::Role::Write,
            GrantRoleRow::Unknown => {
                return Err(ChainError::NeedsUpgrade(
                    "stored grant role needs a newer LastDB".into(),
                ))
            }
        },
        until_ms: grant.until_ms,
        period_ms: grant.period_ms,
        renew_until_ms: grant.renew_until_ms,
        status: None,
    })
}

impl Marker {
    pub(super) fn rows(&self, entry: &SignedEntry) -> Result<Vec<LogRow>, ChainError> {
        let SignedEntry::Grant { body, .. } = entry else {
            return Err(ChainError::Unconfirmed);
        };
        let head = entry.header();
        let grant = GrantOperationGrantRow {
            user_hash: self.user_hash.clone(),
            database_id: self.database.clone(),
            entry_id: entry.id().to_hex(),
            seq: head.seq,
            role: role_to_row(body.role),
            until_ms: body.until_ms,
            period_ms: body.until_ms.saturating_sub(head.time_ms),
            renew_until_ms: body.renew_until_ms,
        };
        let value = serde_json::to_vec(&GrantOperationRow {
            request_hash: self.request_hash.clone(),
            grant,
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
    key: &str,
) -> Result<Option<GrantOperationRow>, ChainError> {
    let Some(bytes) = target
        .store
        .mutation_manager()
        .signed_log_row(key)
        .await
        .map_err(|_| ChainError::Unconfirmed)?
    else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| ChainError::Unconfirmed)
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
    let target = chain_author::owned_target(host, &id)?;
    let encoded = serde_json::to_vec(&request).map_err(|_| ChainError::Unconfirmed)?;
    let request_hash = app_identity_crypto::hex_lower(&Sha256::digest(encoded));
    let scope = match app {
        Some(id) => format!("app:{id}\0{operation}"),
        None => format!("owner\0{operation}"),
    };
    let key = operation_key(&scope);
    if let Some(stored) = lookup_stored(&target, &key).await? {
        if stored.request_hash != request_hash {
            return Err(ChainError::Conflict(
                "Idempotency-Key was used with different grant parameters",
            ));
        }
        let reply = reply_from_row(stored.grant)?;
        super::wake::wake_retry_database(&id);
        return Ok(reply);
    }
    require_enrolled(host, &id)?;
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
        user_hash,
    };
    chain_grant::grant_locked(host, selector, request, Some(marker), &signing).await
}

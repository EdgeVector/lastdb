//! Root-signed app revocation statements (`lastdb:app-revocation:v1`) and
//! release-matching helpers.

use crate::{
    canonicalize, sign, valid_app_id, validate_channel, verify, verifying_key_from_base64,
    ListEntry, SigningKey, SIGNATURE_LEN,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
pub use exemem_cloud_api::registry::{
    AppRevocationStatement, AppRevocationTarget, AppRevocationTargetType, SignedAppRevocation,
    APP_REVOCATION_KIND,
};
use serde_json::{json, Value};

/// Maximum UTF-8 byte length of an optional revocation `reason`.
pub const MAX_REVOCATION_REASON_LEN: usize = 512;

/// Build the canonical JSON statement signed by the root publisher key to revoke
/// a broken release or a compromised signing key.
#[must_use]
pub fn revocation_statement(
    app_id: &str,
    channel: &str,
    api_version: u32,
    target: &AppRevocationTarget,
    reason: Option<&str>,
    revoked_at: &str,
) -> Value {
    let mut statement = json!({
        "kind": APP_REVOCATION_KIND,
        "app_id": app_id,
        "channel": channel,
        "api_version": api_version,
        "target": {
            "type": target.target_type.as_str(),
            "value": target.value,
        },
        "revoked_at": revoked_at,
    });
    if let Some(reason) = reason {
        statement["reason"] = json!(reason);
    }
    statement
}

/// Validate a revocation target selector and its value format.
pub fn validate_revocation_target(target: &AppRevocationTarget) -> Result<(), String> {
    match target.target_type {
        AppRevocationTargetType::Version => {
            if target.value.is_empty() || target.value.len() > 128 {
                return Err("revocation target version must be 1 to 128 bytes".into());
            }
        }
        AppRevocationTargetType::Sha => {
            if target.value.len() != 40
                || !target
                    .value
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err("revocation target sha must be 40 lowercase hex characters".into());
            }
        }
        AppRevocationTargetType::DelegateKey | AppRevocationTargetType::PublisherKey => {
            let vk = verifying_key_from_base64(&target.value).map_err(|e| {
                format!(
                    "invalid revocation target {}: {e}",
                    target.target_type.as_str()
                )
            })?;
            if BASE64.encode(vk.as_bytes()) != target.value {
                return Err(format!(
                    "revocation target {} is not canonical base64",
                    target.target_type.as_str()
                ));
            }
        }
    }
    Ok(())
}

fn validate_statement_fields(statement: &AppRevocationStatement) -> Result<(), String> {
    if statement.kind != APP_REVOCATION_KIND {
        return Err(format!(
            "unsupported revocation statement kind '{}'",
            statement.kind
        ));
    }
    if !valid_app_id(&statement.app_id) {
        return Err("invalid app_id in revocation statement".into());
    }
    validate_channel(&statement.channel)?;
    if statement.api_version == 0 {
        return Err("revocation statement api_version must be positive".into());
    }
    validate_revocation_target(&statement.target)?;
    if let Some(reason) = statement.reason.as_deref() {
        if reason.len() > MAX_REVOCATION_REASON_LEN {
            return Err("revocation reason exceeds 512 bytes".into());
        }
    }
    if statement.revoked_at.trim().is_empty() || statement.revoked_at.len() > 64 {
        return Err("revocation revoked_at timestamp is invalid".into());
    }
    Ok(())
}

/// Sign a [`SignedAppRevocation`] under the owner's root publisher `SigningKey`.
pub fn sign_revocation(
    root_key: &SigningKey,
    app_id: &str,
    channel: &str,
    api_version: u32,
    target: AppRevocationTarget,
    reason: Option<&str>,
    revoked_at: &str,
) -> Result<SignedAppRevocation, String> {
    let statement = AppRevocationStatement {
        kind: APP_REVOCATION_KIND.to_owned(),
        app_id: app_id.to_owned(),
        channel: channel.to_owned(),
        api_version,
        target,
        reason: reason.map(str::to_owned),
        revoked_at: revoked_at.to_owned(),
    };
    validate_statement_fields(&statement)?;
    let value = revocation_statement(
        &statement.app_id,
        &statement.channel,
        statement.api_version,
        &statement.target,
        statement.reason.as_deref(),
        &statement.revoked_at,
    );
    let bytes = canonicalize(&value).map_err(|e| e.to_string())?;
    let sig = sign(root_key, &bytes);
    Ok(SignedAppRevocation {
        statement,
        signer_key: BASE64.encode(root_key.verifying_key().as_bytes()),
        sig: BASE64.encode(sig),
    })
}

/// Verify `revocation` against `expected_channel`, `expected_api_version`, and its
/// embedded `signer_key` over RFC 8785 JCS(`statement`).
pub fn verify_revocation(
    revocation: &SignedAppRevocation,
    expected_channel: &str,
    expected_api_version: u32,
) -> Result<(), String> {
    let stmt = &revocation.statement;
    validate_statement_fields(stmt)?;
    if stmt.channel != expected_channel || stmt.api_version != expected_api_version {
        return Err("revocation does not match catalogue channel and api_version".into());
    }
    let signer_vk = verifying_key_from_base64(&revocation.signer_key)
        .map_err(|e| format!("invalid revocation signer key for {}: {e}", stmt.app_id))?;
    if BASE64.encode(signer_vk.as_bytes()) != revocation.signer_key {
        return Err(format!(
            "revocation signer key for {} is not canonical base64",
            stmt.app_id
        ));
    }
    let raw_sig = BASE64
        .decode(&revocation.sig)
        .map_err(|e| format!("revocation signature is not valid base64: {e}"))?;
    let sig: [u8; SIGNATURE_LEN] = raw_sig
        .try_into()
        .map_err(|_| "revocation signature must be 64 bytes".to_owned())?;
    let value = revocation_statement(
        &stmt.app_id,
        &stmt.channel,
        stmt.api_version,
        &stmt.target,
        stmt.reason.as_deref(),
        &stmt.revoked_at,
    );
    let bytes = canonicalize(&value).map_err(|e| e.to_string())?;
    verify(&signer_vk, &sig, &bytes)
        .map_err(|_| format!("revocation signature does not verify for {}", stmt.app_id))
}

/// Return whether `revocation` applies to `entry`.
#[must_use]
pub fn revocation_matches_entry(revocation: &SignedAppRevocation, entry: &ListEntry) -> bool {
    let stmt = &revocation.statement;
    if stmt.app_id != entry.app_id
        || stmt.channel != entry.channel
        || stmt.api_version != entry.api_version
    {
        return false;
    }
    match stmt.target.target_type {
        AppRevocationTargetType::Version => entry.app_version == stmt.target.value,
        AppRevocationTargetType::Sha => entry.sha == stmt.target.value,
        AppRevocationTargetType::DelegateKey => entry
            .publisher_delegation
            .as_ref()
            .is_some_and(|delegation| delegation.delegate_key == stmt.target.value),
        AppRevocationTargetType::PublisherKey => entry.publisher_key == stmt.target.value,
    }
}

/// Return the first matching revocation in `revocations` for `entry`, if any.
#[must_use]
pub fn matching_revocation<'a>(
    entry: &ListEntry,
    revocations: &'a [SignedAppRevocation],
) -> Option<&'a SignedAppRevocation> {
    revocations
        .iter()
        .find(|revocation| revocation_matches_entry(revocation, entry))
}

/// Return whether any revocation in `revocations` applies to `entry`.
#[must_use]
pub fn is_entry_revoked(entry: &ListEntry, revocations: &[SignedAppRevocation]) -> bool {
    matching_revocation(entry, revocations).is_some()
}

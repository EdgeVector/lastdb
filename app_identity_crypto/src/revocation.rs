//! Root-signed app revocation statements (`lastdb:app-revocation:v1`) and
//! release-matching helpers.

use crate::{
    canonicalize, sign, valid_app_id, validate_channel, verify, verifying_key_from_base64,
    ListEntry, SigningKey, SIGNATURE_LEN,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
pub use lastdb_cloud_api::registry::{
    AppRevocationStatement, AppRevocationTarget, AppRevocationTargetType, SignedAppRevocation,
    APP_REVOCATION_KIND,
};
use serde::Serialize;

/// Maximum UTF-8 byte length of an optional revocation `reason`.
pub const MAX_REVOCATION_REASON_LEN: usize = 512;

fn canonicalize_typed<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    let as_value = serde_json::to_value(value).map_err(|e| e.to_string())?;
    canonicalize(&as_value).map_err(|e| e.to_string())
}

/// Build the canonical statement signed by the root publisher key to revoke
/// a broken release or a compromised signing key.
#[must_use]
pub fn revocation_statement(
    app_id: &str,
    channel: &str,
    api_version: u32,
    target: &AppRevocationTarget,
    reason: Option<&str>,
    revoked_at: &str,
) -> AppRevocationStatement {
    AppRevocationStatement {
        kind: APP_REVOCATION_KIND.to_owned(),
        app_id: app_id.to_owned(),
        channel: channel.to_owned(),
        api_version,
        target: target.clone(),
        reason: reason.map(str::to_owned),
        revoked_at: revoked_at.to_owned(),
    }
}

/// Validate a revocation target selector and its value format.
pub fn validate_revocation_target(target: &AppRevocationTarget) -> Result<(), String> {
    match target.target_type {
        AppRevocationTargetType::Unknown(_) => {
            return Err("unsupported revocation target type".into())
        }
        AppRevocationTargetType::Version => {
            if target.value.is_empty()
                || target.value.len() > 128
                || target.value.chars().any(char::is_control)
            {
                return Err(
                    "revocation target version must be 1 to 128 non-control characters".into(),
                );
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

use crate::tarball::valid_rfc3339;

pub(crate) fn valid_revocation_reason(reason: &str) -> Result<(), String> {
    if reason.len() > MAX_REVOCATION_REASON_LEN {
        return Err("revocation reason exceeds 512 bytes".into());
    }
    if reason.chars().any(char::is_control) {
        return Err("revocation reason must not contain control characters".into());
    }
    Ok(())
}

fn validate_statement_fields(
    statement: &AppRevocationStatement,
    from_list: bool,
) -> Result<(), String> {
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
    match &statement.target.target_type {
        AppRevocationTargetType::Unknown(name)
            if from_list && !name.is_empty() && !name.chars().any(char::is_control) => {}
        _ => validate_revocation_target(&statement.target)?,
    }
    if let Some(reason) = statement.reason.as_deref() {
        valid_revocation_reason(reason)?;
    }
    if !valid_rfc3339(&statement.revoked_at) {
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
    validate_statement_fields(&statement, false)?;
    let bytes = canonicalize_typed(&statement)?;
    let sig = sign(root_key, &bytes);
    Ok(SignedAppRevocation {
        statement,
        signer_key: BASE64.encode(root_key.verifying_key().as_bytes()),
        sig: BASE64.encode(sig),
    })
}

fn verify_signer_and_sig(
    app_id: &str,
    signer_key: &str,
    raw_sig_b64: &str,
    bytes: &[u8],
) -> Result<(), String> {
    let signer_vk = verifying_key_from_base64(signer_key)
        .map_err(|e| format!("invalid revocation signer key for {app_id}: {e}"))?;
    if BASE64.encode(signer_vk.as_bytes()) != signer_key {
        return Err(format!(
            "revocation signer key for {app_id} is not canonical base64"
        ));
    }
    let raw_sig = BASE64
        .decode(raw_sig_b64)
        .map_err(|e| format!("revocation signature is not valid base64: {e}"))?;
    let sig: [u8; SIGNATURE_LEN] = raw_sig
        .try_into()
        .map_err(|_| "revocation signature must be 64 bytes".to_owned())?;
    verify(&signer_vk, &sig, bytes)
        .map_err(|_| format!("revocation signature does not verify for {app_id}"))
}

/// Verify `revocation` against `expected_channel`, `expected_api_version`, and its
/// embedded `signer_key` over RFC 8785 JCS(`statement`).
pub fn verify_revocation(
    revocation: &SignedAppRevocation,
    expected_channel: &str,
    expected_api_version: u32,
) -> Result<(), String> {
    validate_revocation_target(&revocation.statement.target)?;
    verify_list_revocation(revocation, expected_channel, expected_api_version)
}

/// List readers retain signed selectors that this version cannot issue.
pub fn verify_list_revocation(
    revocation: &SignedAppRevocation,
    expected_channel: &str,
    expected_api_version: u32,
) -> Result<(), String> {
    let stmt = &revocation.statement;
    validate_statement_fields(stmt, true)?;
    if stmt.channel != expected_channel || stmt.api_version != expected_api_version {
        return Err("revocation does not match catalogue channel and api_version".into());
    }
    verify_signer_and_sig(
        &stmt.app_id,
        &revocation.signer_key,
        &revocation.sig,
        &canonicalize_typed(stmt)?,
    )
}

/// Return whether `revocation` applies to `entry` under direct publisher-key ownership.
#[must_use]
pub fn revocation_matches_entry(revocation: &SignedAppRevocation, entry: &ListEntry) -> bool {
    let stmt = &revocation.statement;
    let key_wide = matches!(
        stmt.target.target_type,
        AppRevocationTargetType::DelegateKey
            | AppRevocationTargetType::PublisherKey
            | AppRevocationTargetType::Unknown(_)
    );
    if stmt.app_id != entry.app_id
        || (!key_wide && stmt.channel != entry.channel)
        || (!key_wide && stmt.api_version != entry.api_version)
        || revocation.signer_key != entry.publisher_key
    {
        return false;
    }
    match stmt.target.target_type {
        AppRevocationTargetType::Unknown(_) => true,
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

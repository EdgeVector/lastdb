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
use serde_json::{json, Map, Value};

/// Maximum UTF-8 byte length of an optional revocation `reason`.
pub const MAX_REVOCATION_REASON_LEN: usize = 512;

const KNOWN_ENVELOPE_FIELDS: &[&str] = &["statement", "signer_key", "sig"];
const KNOWN_STATEMENT_FIELDS: &[&str] = &[
    "kind",
    "app_id",
    "channel",
    "api_version",
    "target",
    "reason",
    "revoked_at",
];
const KNOWN_TARGET_FIELDS: &[&str] = &["type", "value"];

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

fn verify_signer_and_sig(
    app_id: &str,
    signer_key: &str,
    raw_sig_b64: &str,
    statement_value: &Value,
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
    let bytes = canonicalize(statement_value).map_err(|e| e.to_string())?;
    verify(&signer_vk, &sig, &bytes)
        .map_err(|_| format!("revocation signature does not verify for {app_id}"))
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
    let value = revocation_statement(
        &stmt.app_id,
        &stmt.channel,
        stmt.api_version,
        &stmt.target,
        stmt.reason.as_deref(),
        &stmt.revoked_at,
    );
    verify_signer_and_sig(
        &stmt.app_id,
        &revocation.signer_key,
        &revocation.sig,
        &value,
    )
}

pub(crate) type FutureRevocation = (String, String, String);

pub(crate) fn inspect_v2_revocations(
    raw_revocations: &[Value],
    expected_channel: &str,
    expected_api_version: u32,
) -> Result<(Vec<SignedAppRevocation>, Vec<FutureRevocation>), String> {
    let mut verified = Vec::with_capacity(raw_revocations.len());
    let mut future = Vec::new();
    for raw in raw_revocations {
        let Some(rev_obj) = raw.as_object() else {
            return Err("invalid registry list: revocation must be an object".into());
        };
        match serde_json::from_value::<SignedAppRevocation>(raw.clone()) {
            Ok(rev) if rev.statement.kind == APP_REVOCATION_KIND => {
                verify_revocation(&rev, expected_channel, expected_api_version)?;
                verified.push(rev);
            }
            Ok(rev) if rev.statement.kind.starts_with("lastdb:app-revocation:v") => {
                future.push(verify_future_revocation(
                    rev_obj,
                    expected_channel,
                    expected_api_version,
                    "newer revocation statement version",
                )?);
            }
            Ok(rev) => {
                return Err(format!(
                    "unsupported revocation statement kind '{}'",
                    rev.statement.kind
                ));
            }
            Err(de_err) => {
                future.push(verify_future_revocation(
                    rev_obj,
                    expected_channel,
                    expected_api_version,
                    &de_err.to_string(),
                )?);
            }
        }
    }
    Ok((verified, future))
}

fn str_field<'a>(obj: &'a Map<String, Value>, key: &str, detail: &str) -> Result<&'a str, String> {
    obj.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("invalid registry revocation: {detail}"))
}

fn verify_future_revocation(
    rev_obj: &Map<String, Value>,
    expected_channel: &str,
    expected_api_version: u32,
    detail: &str,
) -> Result<FutureRevocation, String> {
    let invalid = || format!("invalid registry revocation: {detail}");
    let signer_key = str_field(rev_obj, "signer_key", detail)?;
    let sig = str_field(rev_obj, "sig", detail)?;
    let stmt_val = rev_obj.get("statement").ok_or_else(invalid)?;
    let stmt = stmt_val.as_object().ok_or_else(invalid)?;
    let kind = str_field(stmt, "kind", detail)?;
    let app_id = str_field(stmt, "app_id", detail)?;
    let ch = str_field(stmt, "channel", detail)?;
    let api = stmt
        .get("api_version")
        .and_then(Value::as_u64)
        .ok_or_else(invalid)?;
    let revoked_at = str_field(stmt, "revoked_at", detail)?;
    let target = stmt
        .get("target")
        .and_then(Value::as_object)
        .ok_or_else(invalid)?;
    let t_type = str_field(target, "type", detail)?;
    let t_val = target
        .get("value")
        .filter(|v| !v.is_null())
        .ok_or_else(invalid)?;
    if !kind.starts_with("lastdb:app-revocation:")
        || !valid_app_id(app_id)
        || ch != expected_channel
        || api != u64::from(expected_api_version)
        || !valid_rfc3339(revoked_at)
        || t_type.trim().is_empty()
    {
        return Err(invalid());
    }
    if let Some(reason_val) = stmt.get("reason").filter(|v| !v.is_null()) {
        let reason = reason_val.as_str().ok_or_else(invalid)?;
        valid_revocation_reason(reason)?;
    }
    let known_target = serde_json::from_value::<AppRevocationTargetType>(json!(t_type)).ok();
    if let Some(target_type) = known_target {
        let val_str = t_val.as_str().ok_or_else(invalid)?;
        validate_revocation_target(&AppRevocationTarget {
            target_type,
            value: val_str.to_owned(),
        })?;
    } else if !t_val.is_string() && t_val.as_object().is_none_or(serde_json::Map::is_empty) {
        return Err(invalid());
    }
    let has_future_delta = kind != APP_REVOCATION_KIND
        || known_target.is_none()
        || rev_obj
            .keys()
            .any(|k| !KNOWN_ENVELOPE_FIELDS.contains(&k.as_str()))
        || stmt
            .keys()
            .any(|k| !KNOWN_STATEMENT_FIELDS.contains(&k.as_str()))
        || target
            .keys()
            .any(|k| !KNOWN_TARGET_FIELDS.contains(&k.as_str()));
    if !has_future_delta {
        return Err(invalid());
    }
    verify_signer_and_sig(app_id, signer_key, sig, stmt_val)?;
    Ok((
        app_id.to_owned(),
        signer_key.to_owned(),
        format!("entry matches a newer revocation format ({detail})"),
    ))
}

/// Return whether `revocation` applies to `entry` under direct publisher-key ownership.
#[must_use]
pub fn revocation_matches_entry(revocation: &SignedAppRevocation, entry: &ListEntry) -> bool {
    let stmt = &revocation.statement;
    let key_wide = matches!(
        stmt.target.target_type,
        AppRevocationTargetType::DelegateKey | AppRevocationTargetType::PublisherKey
    );
    if stmt.app_id != entry.app_id
        || (!key_wide && stmt.channel != entry.channel)
        || (!key_wide && stmt.api_version != entry.api_version)
        || revocation.signer_key != entry.publisher_key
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

//! Root-signed publisher delegations authorizing independent Ed25519 CI keys.

use crate::{
    canonicalize, sign, valid_app_id, verify, verifying_key_from_base64, SigningKey, VerifyingKey,
    SIGNATURE_LEN,
};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
pub use exemem_cloud_api::registry::{PublisherDelegation, PUBLISHER_DELEGATION_KIND};
use serde_json::{json, Value};

/// Build the canonical JSON statement signed by the root publisher key to delegate
/// listing signatures to `delegate_key` (optionally scoped to `app_id`).
#[must_use]
pub fn delegation_statement(
    publisher_key: &str,
    delegate_key: &str,
    app_id: Option<&str>,
) -> Value {
    let mut statement = json!({
        "kind": PUBLISHER_DELEGATION_KIND,
        "publisher_key": publisher_key,
        "delegate_key": delegate_key,
    });
    if let Some(app_id) = app_id {
        statement["app_id"] = json!(app_id);
    }
    statement
}

/// Sign a [`PublisherDelegation`] under `root_key` authorizing `delegate_key` to sign
/// listings for `app_id` (or any app of the publisher account when `app_id` is `None`).
pub fn sign_delegation(
    root_key: &SigningKey,
    delegate_key: &VerifyingKey,
    app_id: Option<&str>,
) -> Result<PublisherDelegation, String> {
    if let Some(app_id) = app_id {
        if !valid_app_id(app_id) {
            return Err("invalid app_id for publisher delegation".into());
        }
    }
    let root_vk = root_key.verifying_key();
    if delegate_key == &root_vk {
        return Err("delegate key must be distinct from the root publisher key".into());
    }
    let root_b64 = BASE64.encode(root_vk.as_bytes());
    let delegate_b64 = BASE64.encode(delegate_key.as_bytes());
    let statement = delegation_statement(&root_b64, &delegate_b64, app_id);
    let bytes = canonicalize(&statement).map_err(|e| e.to_string())?;
    let sig = sign(root_key, &bytes);
    Ok(PublisherDelegation {
        delegate_key: delegate_b64,
        app_id: app_id.map(str::to_owned),
        root_sig: BASE64.encode(sig),
    })
}

/// Verify `delegation` against `root_key_b64` and optional `listing_app_id`, returning
/// the authorized delegate [`VerifyingKey`] that must sign the listing payload.
pub fn verify_delegation(
    root_key_b64: &str,
    delegation: &PublisherDelegation,
    listing_app_id: Option<&str>,
) -> Result<VerifyingKey, String> {
    let root_vk = verifying_key_from_base64(root_key_b64)
        .map_err(|e| format!("invalid root publisher key: {e}"))?;
    if BASE64.encode(root_vk.as_bytes()) != root_key_b64 {
        return Err("root publisher key is not canonical base64".into());
    }
    let delegate_vk = verifying_key_from_base64(&delegation.delegate_key)
        .map_err(|e| format!("invalid delegate key: {e}"))?;
    if BASE64.encode(delegate_vk.as_bytes()) != delegation.delegate_key {
        return Err("delegate key is not canonical base64".into());
    }
    if delegate_vk == root_vk {
        return Err("delegate key must be distinct from the root publisher key".into());
    }
    if let Some(scoped) = delegation.app_id.as_deref() {
        if !valid_app_id(scoped) {
            return Err("invalid app_id in publisher delegation".into());
        }
        if let Some(expected) = listing_app_id {
            if scoped != expected {
                return Err(format!(
                    "publisher delegation is scoped to '{scoped}', not '{expected}'"
                ));
            }
        }
    }
    let raw_sig = BASE64
        .decode(&delegation.root_sig)
        .map_err(|e| format!("delegation signature is not valid base64: {e}"))?;
    let sig: [u8; SIGNATURE_LEN] = raw_sig
        .try_into()
        .map_err(|_| "delegation signature must be 64 bytes".to_owned())?;
    let statement = delegation_statement(
        root_key_b64,
        &delegation.delegate_key,
        delegation.app_id.as_deref(),
    );
    let bytes = canonicalize(&statement).map_err(|e| e.to_string())?;
    verify(&root_vk, &sig, &bytes)
        .map_err(|_| "publisher delegation signature does not verify".to_owned())?;
    Ok(delegate_vk)
}

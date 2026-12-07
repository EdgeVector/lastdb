//! App-scoped signing and sealed opaque bytes; never exposes a node private key.

use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use encrypted_mailbox::{ContractError, Signed, StandaloneBody, StatementBody};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use zeroize::Zeroizing;

use super::bad;
use crate::exec::reply::HostError;
use crate::host::Host;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AppStatement {
    app: String,
    purpose: String,
    payload: Value,
}

impl StatementBody for AppStatement {
    const DOMAIN: &'static str = "lastdb-app-mailbox-v1";
    fn check(&self) -> Result<(), ContractError> {
        if !app_identity_crypto::valid_app_id(&self.app) || !purpose_ok(&self.purpose) {
            return Err(ContractError::Invalid("mailbox.statement"));
        }
        Ok(())
    }
}
impl StandaloneBody for AppStatement {}

pub(super) fn run(
    action: &str,
    body: &Map<String, Value>,
    app: &str,
    host: &Host,
) -> Result<Value, HostError> {
    match action {
        "sign" => sign(body, app, host),
        "verify" => verify(body, app),
        "seal" => seal(body, app),
        "open" => open(body, app, host),
        _ => Err(bad("unknown mailbox action")),
    }
}

fn key(host: &Host) -> SigningKey {
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    SigningKey::from_bytes(&seed)
}

pub(super) fn identity(host: &Host) -> Result<Value, HostError> {
    let key = key(host);
    let device = crate::device_identity::device_id(&host.home)
        .map_err(|_| HostError::internal("mailbox identity unavailable"))?;
    Ok(json!({"ok":true,
        "node_key": app_identity_crypto::hex_lower(key.verifying_key().as_bytes()),
        "encryption_key": app_identity_crypto::hex_lower(&key.verifying_key().to_montgomery().to_bytes()),
        "device_id": device.to_hex(), "environment": super::mailbox::environment(host)?.as_str()
    }))
}

fn sign(body: &Map<String, Value>, app: &str, host: &Host) -> Result<Value, HostError> {
    let purpose = text(body, "purpose")?;
    let payload = body
        .get("payload")
        .ok_or_else(|| bad("payload is required"))?
        .clone();
    let signed = Signed::sign(
        AppStatement {
            app: app.into(),
            purpose: purpose.into(),
            payload,
        },
        &key(host),
    )
    .map_err(|_| bad("invalid mailbox statement"))?;
    let bytes = Zeroizing::new(
        signed
            .canonical_bytes()
            .map_err(|_| bad("invalid mailbox statement"))?,
    );
    Ok(json!({"ok":true,"statement":STANDARD.encode(&*bytes)}))
}

fn verify(body: &Map<String, Value>, app: &str) -> Result<Value, HostError> {
    let bytes = decode(body, "statement")?;
    let signed: Signed<AppStatement> =
        serde_json::from_slice(&bytes).map_err(|_| bad("invalid mailbox statement"))?;
    signed
        .verify()
        .map_err(|_| bad("invalid mailbox signature"))?;
    if signed.body.app != app
        || signed.body.purpose != text(body, "purpose")?
        || signed
            .canonical_bytes()
            .map_err(|_| bad("invalid mailbox statement"))?
            != *bytes
    {
        return Err(bad("mailbox statement scope mismatch"));
    }
    Ok(json!({"ok":true,"signer":signed.signer.to_hex(),"payload":signed.body.payload}))
}

fn seal(body: &Map<String, Value>, app: &str) -> Result<Value, HostError> {
    let header = serde_json::from_value(
        body.get("header")
            .cloned()
            .ok_or_else(|| bad("header is required"))?,
    )
    .map_err(|_| bad("invalid mailbox header"))?;
    let recipient = encrypted_mailbox::Hex32::from_hex(text(body, "recipient_key")?)
        .map_err(|_| bad("invalid recipient key"))?;
    let plain = decode(body, "plaintext")?;
    let wrapped = Zeroizing::new(
        serde_json::to_vec(&json!({"app":app,"plaintext":STANDARD.encode(&*plain)}))
            .map_err(|_| bad("invalid mailbox plaintext"))?,
    );
    let object = crate::mailbox::seal_mailbox(&header, &wrapped, recipient.as_bytes())
        .map_err(super::mailbox::refuse)?;
    Ok(json!({"ok":true,"object":STANDARD.encode(object)}))
}

fn open(body: &Map<String, Value>, app: &str, host: &Host) -> Result<Value, HostError> {
    let object = decode(body, "object")?;
    let header = encrypted_mailbox::split_object(&object)
        .map_err(|_| bad("invalid mailbox object"))?
        .header;
    let secret = Zeroizing::new(key(host).to_scalar_bytes());
    let plain = crate::mailbox::open_mailbox(&object, &secret).map_err(super::mailbox::refuse)?;
    let wrapped: Value =
        serde_json::from_slice(&plain).map_err(|_| bad("invalid app mailbox envelope"))?;
    if wrapped.get("app").and_then(Value::as_str) != Some(app) {
        return Err(HostError::new(403, "mailbox belongs to another app"));
    }
    let bytes = wrapped
        .get("plaintext")
        .and_then(Value::as_str)
        .ok_or_else(|| bad("invalid app mailbox envelope"))?;
    STANDARD
        .decode(bytes)
        .map_err(|_| bad("invalid app mailbox envelope"))?;
    Ok(json!({"ok":true,"header":header,"plaintext":bytes}))
}

pub(super) fn text<'a>(body: &'a Map<String, Value>, field: &str) -> Result<&'a str, HostError> {
    body.get(field)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| bad(format!("{field} must be a nonempty string")))
}

pub(super) fn decode(
    body: &Map<String, Value>,
    field: &str,
) -> Result<Zeroizing<Vec<u8>>, HostError> {
    let raw = text(body, field)?;
    if raw.len() > 2 * 1024 * 1024 {
        return Err(HostError::new(413, "mailbox payload too large"));
    }
    let bytes = STANDARD
        .decode(raw)
        .map_err(|_| bad(format!("{field} must be base64")))?;
    if STANDARD.encode(&bytes) != raw {
        return Err(bad("noncanonical base64"));
    }
    Ok(Zeroizing::new(bytes))
}

fn purpose_ok(purpose: &str) -> bool {
    !purpose.is_empty()
        && purpose.len() <= 80
        && purpose
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

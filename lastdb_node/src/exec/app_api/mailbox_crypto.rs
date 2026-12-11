//! App-scoped signing and sealed opaque bytes; never exposes a node private key.

use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Map, Value};
use zeroize::Zeroizing;

use crate::mailbox::statement::{self, base64_encoded_len, StatementError};

use super::bad;
use crate::exec::reply::HostError;
use crate::host::Host;

const MAX_ENCODED_FIELD_BYTES: usize = 2 * 1024 * 1024;

/// A statement or envelope refusal, in the terms of the route.
fn refused(error: StatementError) -> HostError {
    match error {
        StatementError::TooLarge(message) => HostError::new(413, message),
        StatementError::Invalid(message) => bad(message),
        StatementError::Forbidden(message) => HostError::new(403, message),
        StatementError::Mailbox(error) => super::mailbox::refuse(error),
    }
}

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
    statement::signing_key(&seed)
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
        .ok_or_else(|| bad("payload is required"))?;
    let bytes = statement::sign(&key(host), app, purpose, payload).map_err(refused)?;
    Ok(json!({"ok":true,"statement":STANDARD.encode(&*bytes)}))
}

fn verify(body: &Map<String, Value>, app: &str) -> Result<Value, HostError> {
    let bytes = decode(body, "statement")?;
    let (signer, payload) =
        statement::verify(&bytes, app, text(body, "purpose")?).map_err(refused)?;
    Ok(json!({"ok":true,"signer":signer,"payload":payload}))
}

fn seal(body: &Map<String, Value>, app: &str) -> Result<Value, HostError> {
    let header: encrypted_mailbox::ObjectHeader = serde_json::from_value(
        body.get("header")
            .cloned()
            .ok_or_else(|| bad("header is required"))?,
    )
    .map_err(|_| bad("invalid mailbox header"))?;
    let recipient = encrypted_mailbox::Hex32::from_hex(text(body, "recipient_key")?)
        .map_err(|_| bad("invalid recipient key"))?;
    let header_len = encrypted_mailbox::associated_data(&header)
        .map_err(|_| bad("invalid mailbox header"))?
        .len();
    let max_object = encrypted_mailbox::ObjectKind::Mailbox.max_bytes();
    let fixed_overhead = header_len
        .saturating_add(encrypted_mailbox::MIN_MAILBOX_CIPHERTEXT_BYTES)
        .saturating_add(b"{\"app\":\"\",\"plaintext\":\"\"}".len())
        .saturating_add(app.len());
    let raw_plain = text(body, "plaintext")?;
    if raw_plain.len() > max_object.saturating_sub(fixed_overhead) {
        return Err(HostError::new(413, "mailbox object exceeds its size cap"));
    }
    let plain = decode(body, "plaintext")?;
    let object = statement::seal(app, &header, &plain, &recipient).map_err(refused)?;
    Ok(json!({"ok":true,"object":STANDARD.encode(object)}))
}

fn open(body: &Map<String, Value>, app: &str, host: &Host) -> Result<Value, HostError> {
    let max_b64 = base64_encoded_len(encrypted_mailbox::ObjectKind::Mailbox.max_bytes());
    let object = decode_capped(body, "object", max_b64)?;
    let secret = Zeroizing::new(key(host).to_scalar_bytes());
    let (header, plaintext) = statement::open(app, &object, &secret).map_err(refused)?;
    Ok(json!({"ok":true,"header":header,"plaintext":plaintext}))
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
    decode_capped(body, field, MAX_ENCODED_FIELD_BYTES)
}

fn decode_capped(
    body: &Map<String, Value>,
    field: &str,
    max_raw_bytes: usize,
) -> Result<Zeroizing<Vec<u8>>, HostError> {
    let raw = text(body, field)?;
    if raw.len() > max_raw_bytes {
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

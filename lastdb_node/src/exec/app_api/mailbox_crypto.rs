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

const MAX_ENCODED_FIELD_BYTES: usize = 2 * 1024 * 1024;
const MAX_SIGNED_STATEMENT_BYTES: usize = (MAX_ENCODED_FIELD_BYTES / 4) * 3;
/// Conservative margin for `Signed<AppStatement>` envelope metadata around `payload`.
const STATEMENT_ENVELOPE_RESERVE: usize = 1024;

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
        let valid_scope = self.app == "owner" || app_identity_crypto::valid_app_id(&self.app);
        if !valid_scope || !purpose_ok(&self.purpose) {
            return Err(ContractError::Invalid("mailbox.statement"));
        }
        Ok(())
    }
}
impl StandaloneBody for AppStatement {}

struct BoundedCount {
    used: usize,
    limit: usize,
}

impl std::io::Write for BoundedCount {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let next = self.used.saturating_add(buf.len());
        if next > self.limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "size limit exceeded",
            ));
        }
        self.used = next;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

const fn base64_encoded_len(raw_len: usize) -> usize {
    raw_len.div_ceil(3) * 4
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
        .ok_or_else(|| bad("payload is required"))?;
    let mut counter = BoundedCount {
        used: 0,
        limit: MAX_SIGNED_STATEMENT_BYTES.saturating_sub(STATEMENT_ENVELOPE_RESERVE),
    };
    serde_json::to_writer(&mut counter, payload)
        .map_err(|_| HostError::new(413, "mailbox payload too large"))?;
    let signed = Signed::sign(
        AppStatement {
            app: app.into(),
            purpose: purpose.into(),
            payload: payload.clone(),
        },
        &key(host),
    )
    .map_err(|_| bad("invalid mailbox statement"))?;
    let bytes = Zeroizing::new(
        signed
            .canonical_bytes()
            .map_err(|_| bad("invalid mailbox statement"))?,
    );
    if base64_encoded_len(bytes.len()) > MAX_ENCODED_FIELD_BYTES {
        return Err(HostError::new(413, "mailbox payload too large"));
    }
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
    let wrapped = Zeroizing::new(
        serde_json::to_vec(&json!({"app":app,"plaintext":STANDARD.encode(&*plain)}))
            .map_err(|_| bad("invalid mailbox plaintext"))?,
    );
    if header_len
        .saturating_add(encrypted_mailbox::MIN_MAILBOX_CIPHERTEXT_BYTES)
        .saturating_add(wrapped.len())
        > max_object
    {
        return Err(HostError::new(413, "mailbox object exceeds its size cap"));
    }
    let object = crate::mailbox::seal_mailbox(&header, &wrapped, recipient.as_bytes())
        .map_err(super::mailbox::refuse)?;
    Ok(json!({"ok":true,"object":STANDARD.encode(object)}))
}

fn open(body: &Map<String, Value>, app: &str, host: &Host) -> Result<Value, HostError> {
    let max_b64 = base64_encoded_len(encrypted_mailbox::ObjectKind::Mailbox.max_bytes());
    let object = decode_capped(body, "object", max_b64)?;
    let header = encrypted_mailbox::split_object(&object)
        .map_err(|_| bad("invalid mailbox object"))?
        .header;
    let secret = Zeroizing::new(key(host).to_scalar_bytes());
    let plain = crate::mailbox::open_mailbox(&object, &secret).map_err(super::mailbox::refuse)?;
    let wrapped: Value =
        serde_json::from_slice(&plain).map_err(|_| bad("invalid app mailbox envelope"))?;
    if wrapped
        .get("app")
        .and_then(Value::as_str)
        .is_some_and(crate::pairing::is_reserved_namespace)
    {
        drop(wrapped);
        drop(plain);
        return Err(HostError::new(
            403,
            "core pairing mailbox cannot be opened through the app API",
        ));
    }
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

fn purpose_ok(purpose: &str) -> bool {
    !purpose.is_empty()
        && purpose.len() <= 80
        && purpose
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

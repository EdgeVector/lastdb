//! App-scoped mailbox statements and the app envelope inside a sealed object.
//!
//! The app API (`POST /v1/x/mailbox`) and the embedded node call the same lines:
//! a statement is signed with the node key under the domain `lastdb-app-mailbox-v1`,
//! and a sealed object carries `{"app", "plaintext"}` so it opens only for its app.
//! Neither path ever hands out the node's private key.

use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use encrypted_mailbox::{
    ContractError, Hex32, ObjectHeader, Signed, StandaloneBody, StatementBody,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use zeroize::Zeroizing;

use super::MailboxError;

const MAX_ENCODED_FIELD_BYTES: usize = 2 * 1024 * 1024;
/// The largest signed statement whose base64 text fits one encoded field.
pub(crate) const MAX_SIGNED_STATEMENT_BYTES: usize = (MAX_ENCODED_FIELD_BYTES / 4) * 3;
/// Conservative margin for `Signed<AppStatement>` envelope metadata around `payload`.
const STATEMENT_ENVELOPE_RESERVE: usize = 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AppStatement {
    pub(crate) app: String,
    pub(crate) purpose: String,
    pub(crate) payload: Value,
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

/// Why a statement or an app envelope was refused.
#[derive(Clone, Copy, Debug)]
pub(crate) enum StatementError {
    /// The payload or object is over its cap.
    TooLarge(&'static str),
    /// The input does not match the statement or envelope contract.
    Invalid(&'static str),
    /// The object belongs to another app, or to the core.
    Forbidden(&'static str),
    /// Sealing or opening failed.
    Mailbox(MailboxError),
}

impl std::fmt::Display for StatementError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge(message) | Self::Invalid(message) | Self::Forbidden(message) => {
                f.write_str(message)
            }
            Self::Mailbox(error) => write!(f, "{error}"),
        }
    }
}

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

pub(crate) const fn base64_encoded_len(raw_len: usize) -> usize {
    raw_len.div_ceil(3) * 4
}

/// Sign `payload` for `app` and `purpose`. Returns the canonical statement bytes.
pub(crate) fn sign(
    key: &SigningKey,
    app: &str,
    purpose: &str,
    payload: &Value,
) -> Result<Zeroizing<Vec<u8>>, StatementError> {
    let mut counter = BoundedCount {
        used: 0,
        limit: MAX_SIGNED_STATEMENT_BYTES.saturating_sub(STATEMENT_ENVELOPE_RESERVE),
    };
    serde_json::to_writer(&mut counter, payload)
        .map_err(|_| StatementError::TooLarge("mailbox payload too large"))?;
    let signed = Signed::sign(
        AppStatement {
            app: app.into(),
            purpose: purpose.into(),
            payload: payload.clone(),
        },
        key,
    )
    .map_err(|_| StatementError::Invalid("invalid mailbox statement"))?;
    let bytes = Zeroizing::new(
        signed
            .canonical_bytes()
            .map_err(|_| StatementError::Invalid("invalid mailbox statement"))?,
    );
    if base64_encoded_len(bytes.len()) > MAX_ENCODED_FIELD_BYTES {
        return Err(StatementError::TooLarge("mailbox payload too large"));
    }
    Ok(bytes)
}

/// Verify canonical statement `bytes` for `app` and `purpose`. Returns the signer's
/// node key (lowercase hex) and the payload.
pub(crate) fn verify(
    bytes: &[u8],
    app: &str,
    purpose: &str,
) -> Result<(String, Value), StatementError> {
    let signed: Signed<AppStatement> = serde_json::from_slice(bytes)
        .map_err(|_| StatementError::Invalid("invalid mailbox statement"))?;
    signed
        .verify()
        .map_err(|_| StatementError::Invalid("invalid mailbox signature"))?;
    if signed.body.app != app
        || signed.body.purpose != purpose
        || signed
            .canonical_bytes()
            .map_err(|_| StatementError::Invalid("invalid mailbox statement"))?
            != bytes
    {
        return Err(StatementError::Invalid("mailbox statement scope mismatch"));
    }
    Ok((signed.signer.to_hex(), signed.body.payload))
}

/// The purpose of a statement, read before it is verified, so a caller that accepts
/// several purposes knows which one to verify.
#[cfg(feature = "embedded")]
pub(crate) fn purpose_of(bytes: &[u8]) -> Result<String, StatementError> {
    let signed: Signed<AppStatement> = serde_json::from_slice(bytes)
        .map_err(|_| StatementError::Invalid("invalid mailbox statement"))?;
    Ok(signed.body.purpose)
}

/// Seal `plain` for `app` to `recipient` (an X25519 public key) under `header`.
pub(crate) fn seal(
    app: &str,
    header: &ObjectHeader,
    plain: &[u8],
    recipient: &Hex32,
) -> Result<Vec<u8>, StatementError> {
    let too_large = StatementError::TooLarge("mailbox object exceeds its size cap");
    let header_len = encrypted_mailbox::associated_data(header)
        .map_err(|_| StatementError::Invalid("invalid mailbox header"))?
        .len();
    let max_object = encrypted_mailbox::ObjectKind::Mailbox.max_bytes();
    let wrapped = Zeroizing::new(
        serde_json::to_vec(&json!({"app":app,"plaintext":STANDARD.encode(plain)}))
            .map_err(|_| StatementError::Invalid("invalid mailbox plaintext"))?,
    );
    if header_len
        .saturating_add(encrypted_mailbox::MIN_MAILBOX_CIPHERTEXT_BYTES)
        .saturating_add(wrapped.len())
        > max_object
    {
        return Err(too_large);
    }
    super::seal_mailbox(header, &wrapped, recipient.as_bytes()).map_err(StatementError::Mailbox)
}

/// Open `object` with `scalar` for `app`. Returns the header and the plaintext as
/// canonical base64 text.
pub(crate) fn open(
    app: &str,
    object: &[u8],
    scalar: &[u8; 32],
) -> Result<(ObjectHeader, String), StatementError> {
    let header = encrypted_mailbox::split_object(object)
        .map_err(|_| StatementError::Invalid("invalid mailbox object"))?
        .header;
    let plain = super::open_mailbox(object, scalar).map_err(StatementError::Mailbox)?;
    let wrapped: Value = serde_json::from_slice(&plain)
        .map_err(|_| StatementError::Invalid("invalid app mailbox envelope"))?;
    if wrapped
        .get("app")
        .and_then(Value::as_str)
        .is_some_and(super::is_reserved_namespace)
    {
        return Err(StatementError::Forbidden(
            "core pairing mailbox cannot be opened through the app API",
        ));
    }
    if wrapped.get("app").and_then(Value::as_str) != Some(app) {
        return Err(StatementError::Forbidden("mailbox belongs to another app"));
    }
    let text = wrapped
        .get("plaintext")
        .and_then(Value::as_str)
        .ok_or(StatementError::Invalid("invalid app mailbox envelope"))?;
    STANDARD
        .decode(text)
        .map_err(|_| StatementError::Invalid("invalid app mailbox envelope"))?;
    Ok((header, text.to_owned()))
}

/// The signing key of a node seed.
pub(crate) fn signing_key(seed: &[u8; 32]) -> SigningKey {
    SigningKey::from_bytes(seed)
}

pub(crate) fn purpose_ok(purpose: &str) -> bool {
    !purpose.is_empty()
        && purpose.len() <= 80
        && purpose
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

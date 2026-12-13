//! App-scoped signing and sealed opaque bytes; never exposes a node private key.

use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use lastdb_api::{
    ConstTrue, MailboxHeader, MailboxIdentityReply, MailboxOpenReply, MailboxOpenRequest,
    MailboxSealReply, MailboxSealRequest, MailboxSignReply, MailboxSignRequest, MailboxVerifyReply,
    MailboxVerifyRequest,
};
use zeroize::Zeroizing;

use crate::mailbox::statement::{self, base64_encoded_len, StatementError};

use super::bad;
use crate::exec::reply::HostError;
use crate::host::Host;

const MAX_ENCODED_FIELD_BYTES: usize = 2 * 1024 * 1024;

/// A statement or envelope refusal, in the terms of the route.
fn refused(error: StatementError) -> HostError {
    match error {
        StatementError::TooLarge(message) => {
            HostError::new(lastdb_api::ErrorCode::TooLarge, message)
        }
        StatementError::Invalid(message) => bad(message),
        StatementError::Forbidden(message) => {
            HostError::new(lastdb_api::ErrorCode::PermissionDenied, message)
        }
        StatementError::Mailbox(error) => super::mailbox::refuse(error),
    }
}

fn key(host: &Host) -> SigningKey {
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    statement::signing_key(&seed)
}

/// This node's signing key (Ed25519) as 64 lowercase hex characters.
pub(super) fn node_key(host: &Host) -> String {
    app_identity_crypto::hex_lower(key(host).verifying_key().as_bytes())
}

pub(super) fn identity(host: &Host) -> Result<MailboxIdentityReply, HostError> {
    let key = key(host);
    let device = crate::device_identity::device_id(&host.home)
        .map_err(|_| HostError::internal("mailbox identity unavailable"))?;
    Ok(MailboxIdentityReply {
        ok: ConstTrue,
        node_key: app_identity_crypto::hex_lower(key.verifying_key().as_bytes()),
        encryption_key: app_identity_crypto::hex_lower(
            &key.verifying_key().to_montgomery().to_bytes(),
        ),
        device_id: device.to_hex(),
        environment: super::mailbox::wire_environment(super::mailbox::environment(host)?),
    })
}

pub(super) fn sign(
    request: &MailboxSignRequest,
    app: &str,
    host: &Host,
) -> Result<MailboxSignReply, HostError> {
    let purpose = text(&request.purpose, "purpose")?;
    let bytes = statement::sign(&key(host), app, purpose, &request.payload).map_err(refused)?;
    Ok(MailboxSignReply {
        ok: ConstTrue,
        statement: STANDARD.encode(&*bytes),
    })
}

pub(super) fn verify(
    request: &MailboxVerifyRequest,
    app: &str,
) -> Result<MailboxVerifyReply, HostError> {
    let bytes = decode(&request.statement, "statement")?;
    let (signer, payload) =
        statement::verify(&bytes, app, text(&request.purpose, "purpose")?).map_err(refused)?;
    Ok(MailboxVerifyReply {
        ok: ConstTrue,
        signer,
        payload,
    })
}

/// The contract header as the mailbox object header. Both write the same JSON object.
fn object_header(header: &MailboxHeader) -> Result<encrypted_mailbox::ObjectHeader, HostError> {
    serde_json::to_value(header)
        .and_then(serde_json::from_value)
        .map_err(|_| bad("invalid mailbox header"))
}

/// The mailbox object header as the contract header.
fn wire_header(header: &encrypted_mailbox::ObjectHeader) -> Result<MailboxHeader, HostError> {
    serde_json::to_value(header)
        .and_then(serde_json::from_value)
        .map_err(|_| HostError::internal("mailbox header does not match the contract"))
}

pub(super) fn seal(request: &MailboxSealRequest, app: &str) -> Result<MailboxSealReply, HostError> {
    let header = object_header(&request.header)?;
    let recipient =
        encrypted_mailbox::Hex32::from_hex(text(&request.recipient_key, "recipient_key")?)
            .map_err(|_| bad("invalid recipient key"))?;
    let header_len = encrypted_mailbox::associated_data(&header)
        .map_err(|_| bad("invalid mailbox header"))?
        .len();
    let max_object = encrypted_mailbox::ObjectKind::Mailbox.max_bytes();
    let fixed_overhead = header_len
        .saturating_add(encrypted_mailbox::MIN_MAILBOX_CIPHERTEXT_BYTES)
        .saturating_add(b"{\"app\":\"\",\"plaintext\":\"\"}".len())
        .saturating_add(app.len());
    let raw_plain = text(&request.plaintext, "plaintext")?;
    if raw_plain.len() > max_object.saturating_sub(fixed_overhead) {
        return Err(HostError::new(
            lastdb_api::ErrorCode::TooLarge,
            "mailbox object exceeds its size cap",
        ));
    }
    let plain = decode(raw_plain, "plaintext")?;
    let object = statement::seal(app, &header, &plain, &recipient).map_err(refused)?;
    Ok(MailboxSealReply {
        ok: ConstTrue,
        object: STANDARD.encode(object),
    })
}

pub(super) fn open(
    request: &MailboxOpenRequest,
    app: &str,
    host: &Host,
) -> Result<MailboxOpenReply, HostError> {
    let max_b64 = base64_encoded_len(encrypted_mailbox::ObjectKind::Mailbox.max_bytes());
    let object = decode_capped(&request.object, "object", max_b64)?;
    let secret = Zeroizing::new(key(host).to_scalar_bytes());
    let (header, plaintext) = statement::open(app, &object, &secret).map_err(refused)?;
    Ok(MailboxOpenReply {
        ok: ConstTrue,
        header: wire_header(&header)?,
        plaintext,
    })
}

/// A required string field: present and not empty.
pub(super) fn text<'a>(value: &'a str, field: &str) -> Result<&'a str, HostError> {
    if value.is_empty() {
        return Err(bad(format!("{field} must be a nonempty string")));
    }
    Ok(value)
}

pub(super) fn decode(value: &str, field: &str) -> Result<Zeroizing<Vec<u8>>, HostError> {
    decode_capped(value, field, MAX_ENCODED_FIELD_BYTES)
}

fn decode_capped(
    value: &str,
    field: &str,
    max_raw_bytes: usize,
) -> Result<Zeroizing<Vec<u8>>, HostError> {
    let raw = text(value, field)?;
    if raw.len() > max_raw_bytes {
        return Err(HostError::new(
            lastdb_api::ErrorCode::TooLarge,
            "mailbox payload too large",
        ));
    }
    let bytes = STANDARD
        .decode(raw)
        .map_err(|_| bad(format!("{field} must be base64")))?;
    if STANDARD.encode(&bytes) != raw {
        return Err(bad("noncanonical base64"));
    }
    Ok(Zeroizing::new(bytes))
}

//! The owner's signed invite token, and the one command that carries it.

use app_identity_crypto::SigningKey;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use encrypted_mailbox::{
    invite_request_address, invite_response_address, require_x25519_key, voucher_hash, DatabaseId,
    Hex32, InviteToken, Millis, NodeKey, ObjectAddress, Role, Secret, Signed, Voucher,
    MAX_INVITE_GRANT_MS,
};
use rand::RngCore;

use super::super::{contract_err, ensure_enabled, MailboxError};

/// The redeem command, without the token argument.
pub const REDEEM_COMMAND: &str = "lastdb mailbox invite redeem";

/// What the owner keeps after signing an invite. Debug output does not print it.
pub struct IssuedInvite {
    /// One shell command. The token is its last argument.
    pub command: String,
    /// `m/` address of the request.
    pub request: ObjectAddress,
    /// `m/` address of the response.
    pub response: ObjectAddress,
    /// Exclusive end, at most 24 hours after issue.
    pub ends_at_ms: u64,
    /// Hash ExeMem stores. The raw voucher stays inside `token`.
    pub voucher_hash_hex: String,
    /// Canonical `Signed<InviteToken>` bytes.
    pub token: Vec<u8>,
}

/// Fields the owner supplies. The secret and voucher are generated here.
pub struct IssueInvite {
    /// Owner name shown with the key fingerprint.
    pub display_name: String,
    /// Database the grant will name, 64 lowercase hex characters.
    pub database_id: String,
    /// Role the owner will grant.
    pub role: Role,
    /// Milliseconds since the epoch. Zero is rejected.
    pub now_ms: u64,
}

/// Sign a 24-hour invite. The voucher is not registered here.
pub fn issue(key: &SigningKey, input: &IssueInvite) -> Result<IssuedInvite, MailboxError> {
    ensure_enabled()?;
    let ends = invite_end(input.now_ms)?;
    let secret = fresh_secret()?;
    let voucher = fresh_voucher()?;
    let body = InviteToken {
        node_key: node_key(key),
        encryption_key: encryption_public(key)?,
        display_name: input.display_name.clone(),
        invite_secret: secret.clone(),
        voucher: voucher.clone(),
        database_id: database_id(&input.database_id)?,
        role: input.role,
        issued_at_ms: Millis::from_u64(input.now_ms),
        ends_at_ms: Millis::from_u64(ends),
    };
    let signed = Signed::sign(body, key).map_err(contract_err)?;
    let token = signed.canonical_bytes().map_err(contract_err)?;
    let word = URL_SAFE_NO_PAD.encode(&token);
    Ok(IssuedInvite {
        command: format!("{REDEEM_COMMAND} {word}"),
        request: invite_request_address(secret.as_bytes()),
        response: invite_response_address(secret.as_bytes()),
        ends_at_ms: ends,
        voucher_hash_hex: app_identity_crypto::hex_lower(&voucher_hash(&voucher)),
        token,
    })
}

/// Parse the command argument and verify the owner's signature.
pub fn parse_token(word: &str) -> Result<Signed<InviteToken>, MailboxError> {
    ensure_enabled()?;
    if word.is_empty() || word.len() > 8192 || word.bytes().any(|byte| byte.is_ascii_whitespace()) {
        return Err(MailboxError::Contract("invite"));
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(word)
        .map_err(|_| MailboxError::Contract("invite"))?;
    if URL_SAFE_NO_PAD.encode(&bytes) != word {
        return Err(MailboxError::Contract("invite"));
    }
    let signed: Signed<InviteToken> =
        serde_json::from_slice(&bytes).map_err(|_| MailboxError::Contract("invite"))?;
    signed
        .verify()
        .map_err(|_| MailboxError::Contract("invite"))?;
    let canonical = signed.canonical_bytes().map_err(contract_err)?;
    if !super::request::same_bytes(&canonical, &bytes) {
        return Err(MailboxError::Contract("invite"));
    }
    Ok(signed)
}

/// Montgomery form of the node key. It is the invite encryption key.
pub fn encryption_public(key: &SigningKey) -> Result<Hex32, MailboxError> {
    let public = Hex32::from_bytes(key.verifying_key().to_montgomery().to_bytes());
    require_x25519_key(public).map_err(contract_err)?;
    Ok(public)
}

/// X25519 secret of the node key. Callers use it only to open a sealed object.
pub fn encryption_secret(key: &SigningKey) -> [u8; 32] {
    key.to_scalar_bytes()
}

pub(super) fn node_key(key: &SigningKey) -> NodeKey {
    NodeKey::from_bytes(key.verifying_key().to_bytes())
}

fn invite_end(now_ms: u64) -> Result<u64, MailboxError> {
    if now_ms == 0 {
        return Err(MailboxError::Contract("invite.end"));
    }
    now_ms
        .checked_add(MAX_INVITE_GRANT_MS)
        .ok_or(MailboxError::Contract("invite.end"))
}

fn database_id(hex: &str) -> Result<DatabaseId, MailboxError> {
    DatabaseId::from_hex(hex).map_err(|_| MailboxError::Contract("invite"))
}

fn fresh_secret() -> Result<Secret, MailboxError> {
    Secret::from_bytes(random_bytes()).map_err(contract_err)
}

fn fresh_voucher() -> Result<Voucher, MailboxError> {
    Voucher::from_bytes(random_bytes()).map_err(contract_err)
}

fn random_bytes() -> [u8; 32] {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes
}

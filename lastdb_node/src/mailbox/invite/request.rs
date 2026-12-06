//! The joiner's sealed request, and the retry that recognizes its own upload.

use app_identity_crypto::SigningKey;
use encrypted_mailbox::{
    invite_possession_proof, invite_request_address, Hex32, InviteRequest, InviteToken, Millis,
    ObjectHeader, ObjectKind, Signed, OBJECT_VERSION,
};

use super::super::{ensure_enabled, MailboxError};
use super::token::{encryption_public, node_key};

/// What a rejected upload means after the joiner reads the request address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryDecision {
    /// The stored object is this node's request. Poll the response.
    Continue,
}

/// Seal the join request to the owner. The caller persists the bytes before uploading.
pub fn seal_request(
    key: &SigningKey,
    token: &Signed<InviteToken>,
    display_name: &str,
    now_ms: u64,
) -> Result<Vec<u8>, MailboxError> {
    ensure_enabled()?;
    if now_ms == 0 || now_ms >= token.body.ends_at_ms.get() {
        return Err(MailboxError::Expired);
    }
    let joiner = node_key(key);
    let encryption = encryption_public(key)?;
    let address = invite_request_address(token.body.invite_secret.as_bytes());
    let proof = Hex32::from_bytes(invite_possession_proof(
        &token.body.invite_secret,
        joiner,
        encryption,
        token.body.node_key,
        &address,
    ));
    let header = ObjectHeader {
        version: OBJECT_VERSION,
        kind: ObjectKind::Mailbox,
        address,
        issued_at_ms: Millis::from_u64(now_ms),
    };
    let body = InviteRequest {
        node_key: joiner,
        encryption_key: encryption,
        display_name: display_name.to_owned(),
        proof,
    };
    let signed = Signed::sign_for_header(&header, body, key).map_err(super::super::contract_err)?;
    let plain = signed
        .canonical_bytes_for_header(&header)
        .map_err(super::super::contract_err)?;
    super::super::seal_mailbox(&header, &plain, token.body.encryption_key.as_bytes())
}

/// Compare a stored object with the request this node persisted.
pub fn retry_decision(local: &[u8], remote: &[u8]) -> Result<RetryDecision, MailboxError> {
    if same_bytes(local, remote) {
        Ok(RetryDecision::Continue)
    } else {
        Err(MailboxError::AlreadyUsed)
    }
}

pub(crate) fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (one, other) in left.iter().zip(right) {
        diff |= one ^ other;
    }
    diff == 0
}

//! Open a request, sign the join, and open the owner's response.

use app_identity_crypto::SigningKey;
use encrypted_mailbox::{
    accept_invite_join, accept_invite_request, invite_request_address, invite_response_address,
    AcceptedInviteJoin, AcceptedInviteRequest, EntryHash, InviteJoin, InviteJoinRead,
    InviteRequestRead, InviteToken, Millis, ObjectHeader, ObjectKind, ReadKey, Signed,
    OBJECT_VERSION,
};
use zeroize::Zeroizing;

use super::super::{contract_err, ensure_enabled, MailboxError};
use super::token::{encryption_secret, node_key};

/// Grant facts the signed log returned. The join ends at `until_ms`.
pub struct JoinMaterial<'a> {
    /// Joiner key from the accepted request.
    pub joiner: encrypted_mailbox::NodeKey,
    /// Joiner encryption key from the accepted request.
    pub joiner_encryption: encrypted_mailbox::Hex32,
    /// Content read key of the database.
    pub read_key: &'a [u8; 32],
    /// Entry hash of the grant, 64 lowercase hex characters.
    pub entry_hash: &'a str,
    /// Exclusive grant end. It is inside the token window.
    pub until_ms: u64,
    /// Milliseconds since the epoch.
    pub now_ms: u64,
}

/// Open a request object and accept it for this token.
pub fn open_request(
    object: &[u8],
    owner: &SigningKey,
    token: &Signed<InviteToken>,
    now_ms: u64,
) -> Result<AcceptedInviteRequest, MailboxError> {
    ensure_enabled()?;
    let secret = encryption_secret(owner);
    let (header, plain) = opened(object, &secret)?;
    let read = InviteRequestRead {
        address: invite_request_address(token.body.invite_secret.as_bytes()),
        owner: token.body.node_key,
        secret: token.body.invite_secret.clone(),
        token_issued_at_ms: token.body.issued_at_ms.get(),
        token_ends_at_ms: token.body.ends_at_ms.get(),
        now_ms,
        prior_issued_at_ms: None,
    };
    accept_invite_request(&header, &plain, &read).map_err(contract_err)
}

/// Seal the join to the joiner after the grant is on the signed log.
pub fn seal_join(
    owner: &SigningKey,
    token: &Signed<InviteToken>,
    material: &JoinMaterial<'_>,
) -> Result<Vec<u8>, MailboxError> {
    ensure_enabled()?;
    if material.now_ms == 0 || material.now_ms >= token.body.ends_at_ms.get() {
        return Err(MailboxError::Expired);
    }
    let address = invite_response_address(token.body.invite_secret.as_bytes());
    let header = ObjectHeader {
        version: OBJECT_VERSION,
        kind: ObjectKind::Mailbox,
        address,
        issued_at_ms: Millis::from_u64(material.now_ms),
    };
    let body = InviteJoin {
        joiner: material.joiner,
        database_id: token.body.database_id,
        role: token.body.role,
        grant_entry_hash: entry_hash(material.entry_hash)?,
        grant_until_ms: Millis::from_u64(material.until_ms),
        read_key: ReadKey::from_bytes(*material.read_key).map_err(contract_err)?,
    };
    let signed = Signed::sign_for_header(&header, body, owner).map_err(contract_err)?;
    let plain = Zeroizing::new(
        signed
            .canonical_bytes_for_header(&header)
            .map_err(contract_err)?,
    );
    super::super::seal_mailbox(&header, &plain, material.joiner_encryption.as_bytes())
}

/// Open the response and accept it for this joiner and token.
pub fn open_join(
    object: &[u8],
    joiner: &SigningKey,
    token: &Signed<InviteToken>,
    now_ms: u64,
) -> Result<AcceptedInviteJoin, MailboxError> {
    ensure_enabled()?;
    let secret = encryption_secret(joiner);
    let (header, plain) = opened(object, &secret)?;
    let read = InviteJoinRead {
        address: invite_response_address(token.body.invite_secret.as_bytes()),
        owner: token.body.node_key,
        joiner: node_key(joiner),
        database_id: token.body.database_id,
        role: token.body.role,
        token_issued_at_ms: token.body.issued_at_ms.get(),
        token_ends_at_ms: token.body.ends_at_ms.get(),
        now_ms,
        prior_issued_at_ms: None,
    };
    accept_invite_join(&header, &plain, &read).map_err(contract_err)
}

fn opened(
    object: &[u8],
    secret: &[u8; 32],
) -> Result<(ObjectHeader, Zeroizing<Vec<u8>>), MailboxError> {
    let sealed = encrypted_mailbox::split_object(object).map_err(contract_err)?;
    let plain = super::super::open_mailbox(object, secret)?;
    Ok((sealed.header, plain))
}

fn entry_hash(hex: &str) -> Result<EntryHash, MailboxError> {
    EntryHash::from_hex(hex).map_err(|_| MailboxError::Contract("invite.join"))
}

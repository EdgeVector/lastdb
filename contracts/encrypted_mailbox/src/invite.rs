//! Owner-issued invite token, and the two sealed mailbox objects that redeem it.
//!
//! There is no node-to-node session. The request address and the signed,
//! sealed request take the place of a session nonce. The first upload of the
//! request wins. The owner signs the grant only for the joiner key in that proof.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::contact::display_name_ok;
use crate::signed::require_node_key;
use crate::{
    require_x25519_key, ContractError, DatabaseId, EntryHash, Hex32, Millis, NodeKey,
    ObjectAddress, ObjectBody, ObjectKind, ReadKey, Role, Secret, StandaloneBody, StatementBody,
    Voucher, MAX_INVITE_GRANT_MS,
};

/// Signing domain for an [`InviteToken`].
pub const INVITE_DOMAIN: &str = "lastdb-invite-token-v1";
/// Signing domain for an [`InviteRequest`].
pub const INVITE_REQUEST_BODY_DOMAIN: &str = "lastdb-invite-request-v1";
/// Signing domain for an [`InviteJoin`].
pub const INVITE_JOIN_DOMAIN: &str = "lastdb-invite-join-v1";
/// Domain mixed into an invite possession proof.
pub const INVITE_PROOF_DOMAIN: &[u8] = b"lastdb-invite-proof-v1";
/// Domain mixed into the hash LastDB Cloud stores for a voucher.
pub const VOUCHER_HASH_DOMAIN: &[u8] = b"lastdb-invite-voucher-v1";

/// Invite token, passed inline as an argument of the install command.
///
/// A bearer secret only until it is redeemed. The voucher is single use, and
/// the join is sealed to the joiner, so a copy in shell history or the process
/// list is useless after redemption. The read key is not in the token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InviteToken {
    /// Owner node key. It must be the statement signer.
    pub node_key: NodeKey,
    /// Owner X25519 key. The joiner seals the request to this key.
    pub encryption_key: Hex32,
    /// Owner name, shown with the key fingerprint.
    pub display_name: String,
    /// Fresh 32-byte secret. It names the request and response addresses.
    pub invite_secret: Secret,
    /// One-time upload voucher. LastDB Cloud stores only [`voucher_hash`].
    pub voucher: Voucher,
    /// Database the grant will name.
    pub database_id: DatabaseId,
    /// Role the owner will grant to the joiner key in the proof.
    pub role: Role,
    /// When the owner signed the token, milliseconds since the epoch.
    pub issued_at_ms: Millis,
    /// Exclusive end. At most 24 hours after `issued_at_ms`.
    pub ends_at_ms: Millis,
}

impl StatementBody for InviteToken {
    const DOMAIN: &'static str = INVITE_DOMAIN;

    fn check(&self) -> Result<(), ContractError> {
        require_node_key(self.node_key)?;
        require_x25519_key(self.encryption_key)?;
        self.invite_secret.check()?;
        self.voucher.check()?;
        if self.database_id == Hex32::ZERO || !display_name_ok(&self.display_name) {
            return Err(ContractError::Invalid("invite"));
        }
        check_invite_end(self.issued_at_ms.get(), self.ends_at_ms.get())
    }

    fn check_signer(&self, signer: NodeKey) -> Result<(), ContractError> {
        if self.node_key == signer {
            Ok(())
        } else {
            Err(ContractError::Invalid("invite.signer"))
        }
    }
}

impl StandaloneBody for InviteToken {}

/// Join request. The joiner signs it bound to its [`crate::ObjectHeader`] and
/// seals it to the owner's encryption key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InviteRequest {
    /// Joiner node key. It must be the statement signer.
    pub node_key: NodeKey,
    /// Joiner X25519 key. The owner seals the [`InviteJoin`] response to this key.
    pub encryption_key: Hex32,
    /// Name shown to the owner with the key fingerprint.
    pub display_name: String,
    /// [`invite_possession_proof`] for this secret, joiner, joiner encryption key,
    /// owner, and request address.
    pub proof: Hex32,
}

impl StatementBody for InviteRequest {
    const DOMAIN: &'static str = INVITE_REQUEST_BODY_DOMAIN;

    fn check(&self) -> Result<(), ContractError> {
        require_node_key(self.node_key)?;
        require_x25519_key(self.encryption_key)?;
        if self.proof == Hex32::ZERO || !display_name_ok(&self.display_name) {
            return Err(ContractError::Invalid("invite.request"));
        }
        Ok(())
    }

    fn check_signer(&self, signer: NodeKey) -> Result<(), ContractError> {
        if self.node_key == signer {
            Ok(())
        } else {
            Err(ContractError::Invalid("invite.request.signer"))
        }
    }
}

impl ObjectBody for InviteRequest {
    const KIND: ObjectKind = ObjectKind::Mailbox;
}

/// What the owner seals to the joiner after the grant is on the signed log.
///
/// Catch-up is the existing relay: `log.streams` head listing, then `log.read`.
/// This body carries the read key and the grant entry, not a peer address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InviteJoin {
    /// Joiner key the grant names. It is the key from the request proof.
    pub joiner: NodeKey,
    /// Database named by the token.
    pub database_id: DatabaseId,
    /// Role on the ordinary grant.
    pub role: Role,
    /// `mutation_log` entry hash of the grant published for `joiner`.
    pub grant_entry_hash: EntryHash,
    /// Exclusive grant end. No later than the token's `ends_at_ms`.
    pub grant_until_ms: Millis,
    /// Content read key for the database.
    pub read_key: ReadKey,
}

impl StatementBody for InviteJoin {
    const DOMAIN: &'static str = INVITE_JOIN_DOMAIN;

    fn check(&self) -> Result<(), ContractError> {
        require_node_key(self.joiner)?;
        self.read_key.check()?;
        if self.database_id == Hex32::ZERO
            || self.grant_entry_hash == Hex32::ZERO
            || self.grant_until_ms.get() == 0
        {
            return Err(ContractError::Invalid("invite.join"));
        }
        Ok(())
    }
}

impl ObjectBody for InviteJoin {
    const KIND: ObjectKind = ObjectKind::Mailbox;
}

/// Whether `issued_at_ms` is non-zero and `ends_at_ms` is within 24 hours after it.
pub fn check_invite_end(issued_at_ms: u64, ends_at_ms: u64) -> Result<(), ContractError> {
    if issued_at_ms == 0 {
        return Err(ContractError::Invalid("invite.end"));
    }
    let Some(life) = ends_at_ms.checked_sub(issued_at_ms) else {
        return Err(ContractError::Invalid("invite.end"));
    };
    if life == 0 || life > MAX_INVITE_GRANT_MS {
        return Err(ContractError::Invalid("invite.end"));
    }
    Ok(())
}

/// Whether the grant end is inside the token window, and no later than the token.
pub fn check_grant_end(
    token_issued_ms: u64,
    token_end_ms: u64,
    grant_until_ms: u64,
) -> Result<(), ContractError> {
    check_invite_end(token_issued_ms, token_end_ms)?;
    if grant_until_ms <= token_issued_ms || grant_until_ms > token_end_ms {
        return Err(ContractError::Invalid("invite.grant"));
    }
    Ok(())
}

/// Prove possession of `secret` for this joiner, joiner encryption key, owner, and request address.
///
/// The output does not contain the secret. The request address is the nonce:
/// it is unique to this invite, and the signed request binds the joiner node
/// and encryption keys. The owner signs the grant only for `joiner`.
#[must_use]
pub fn invite_possession_proof(
    secret: &Secret,
    joiner: NodeKey,
    joiner_encryption_key: Hex32,
    owner: NodeKey,
    request_address: &ObjectAddress,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(INVITE_PROOF_DOMAIN);
    hasher.update([0u8]);
    hasher.update(secret.as_bytes());
    hasher.update(joiner.as_bytes());
    hasher.update(joiner_encryption_key.as_bytes());
    hasher.update(owner.as_bytes());
    hasher.update(request_address.as_bytes());
    hasher.finalize().into()
}

/// Hash LastDB Cloud stores for `voucher`. The raw voucher stays in the token.
#[must_use]
pub fn voucher_hash(voucher: &Voucher) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(VOUCHER_HASH_DOMAIN);
    hasher.update([0u8]);
    hasher.update(voucher.as_bytes());
    hasher.finalize().into()
}

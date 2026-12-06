//! An owner-issued invite token. It is not a mailbox note.
//!
//! The owner signs the token. The new node proves it holds `invite_secret`
//! without sending that secret. The proof binds the owner's challenge, the
//! joiner's key, and the owner key in the token. The owner signs the grant
//! only for that joiner key. The first node to redeem a token is the only one.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::contact::display_name_ok;
use crate::notes::check_dial_addresses;
use crate::signed::require_node_key;
use crate::{
    ContractError, DatabaseId, Hex32, Millis, NodeKey, Role, Secret, StatementBody,
    MAX_INVITE_GRANT_MS,
};

/// Signing domain for an [`InviteToken`].
pub const INVITE_DOMAIN: &str = "lastdb-invite-token-v1";
/// Domain mixed into an invite possession proof.
pub const INVITE_PROOF_DOMAIN: &[u8] = b"lastdb-invite-proof-v1";

/// What the owner puts in the invite command.
///
/// The token is a bearer secret. Callers pass the signed form on stdin or a
/// prompt, not as a process argument. Join material and the owner's mailbox
/// secret are not in the token; the owner returns those on the handshake.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InviteToken {
    /// Owner node key. It must be the statement signer.
    pub node_key: NodeKey,
    /// Owner X25519 encryption key.
    pub encryption_key: Hex32,
    /// Owner name, shown with the key fingerprint.
    pub display_name: String,
    /// Sorted unique addresses where the owner's node accepts the handshake.
    pub direct_addresses: Vec<String>,
    /// Sorted unique relayed addresses for the same handshake.
    pub relayed_addresses: Vec<String>,
    /// Fresh single-use secret. The new node proves it holds this.
    pub invite_secret: Secret,
    /// Database the grant will name.
    pub database_id: DatabaseId,
    /// Role the owner will grant to the key that redeems this token.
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
        self.invite_secret.check()?;
        if self.encryption_key == Hex32::ZERO
            || self.database_id == Hex32::ZERO
            || !display_name_ok(&self.display_name)
        {
            return Err(ContractError::Invalid("invite"));
        }
        check_dial_addresses(
            &self.direct_addresses,
            &self.relayed_addresses,
            "invite.addresses",
        )?;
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

/// Whether `ends_at_ms` is within 24 hours after `issued_at_ms`.
pub fn check_invite_end(issued_at_ms: u64, ends_at_ms: u64) -> Result<(), ContractError> {
    let Some(life) = ends_at_ms.checked_sub(issued_at_ms) else {
        return Err(ContractError::Invalid("invite.end"));
    };
    if life == 0 || life > MAX_INVITE_GRANT_MS {
        return Err(ContractError::Invalid("invite.end"));
    }
    Ok(())
}

/// Prove possession of `secret` for this connection and this joiner.
///
/// `challenge` is a fresh 32-byte nonce the owner chose for this connection.
/// `joiner` is the new node's Ed25519 key. `owner` is the owner key in the
/// invite token, which the session is authenticated against. The output does
/// not contain the secret. The owner recomputes this value and signs the grant
/// only for `joiner`. A proof for another challenge or another key does not match.
#[must_use]
pub fn invite_possession_proof(
    secret: &Secret,
    challenge: &[u8; 32],
    joiner: NodeKey,
    owner: NodeKey,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(INVITE_PROOF_DOMAIN);
    hasher.update([0u8]);
    hasher.update(secret.as_bytes());
    hasher.update(challenge);
    hasher.update(joiner.as_bytes());
    hasher.update(owner.as_bytes());
    hasher.finalize().into()
}

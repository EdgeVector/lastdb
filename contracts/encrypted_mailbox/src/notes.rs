//! Bundle notes: invitations and contact cards.

use serde::{Deserialize, Serialize};

use crate::signed::require_node_key;
use crate::{
    ContractError, DatabaseId, DeviceId, EntryHash, Hex32, Millis, NodeKey, ReadKey, Role, Secret,
    StatementBody, MAX_MAILBOX_OBJECT_BYTES, MAX_NOTE_LIFETIME_MS,
};

/// Signing domain for a mailbox [`Bundle`].
pub const BUNDLE_DOMAIN: &str = "lastdb-mailbox-bundle-v1";
/// Most notes in one bundle.
pub const MAX_NOTES: usize = 16;
/// Most direct or relayed addresses on one contact card.
pub const MAX_CARD_ADDRESSES: usize = 8;
const MAX_ADDRESS_LEN: usize = 1024;

/// Entry hash of the ordinary publisher-signed grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantReference {
    /// `mutation_log` entry hash of the grant already published for this invite.
    pub entry_hash: EntryHash,
}

/// What the invitee needs, besides the grant, to open the database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinMaterial {
    /// Content read key for the database named by the invitation.
    pub read_key: ReadKey,
}

/// One device's current dial card.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContactCardBody {
    /// Node key of the device's owner. It must match the bundle signer.
    pub node_key: NodeKey,
    /// Device that owns this card. The note slot is this id's hex.
    pub device_id: DeviceId,
    /// SHA-256 of the transport public key the session must present.
    pub transport_key_hash: Hex32,
    /// Sorted unique direct multiaddrs.
    pub direct_addresses: Vec<String>,
    /// Sorted unique relayed multiaddrs.
    pub relayed_addresses: Vec<String>,
}

impl ContactCardBody {
    pub(crate) fn check(&self) -> Result<(), ContractError> {
        require_node_key(self.node_key)?;
        if self.device_id == Hex32::ZERO || self.transport_key_hash == Hex32::ZERO {
            return Err(ContractError::Invalid("contact_card"));
        }
        check_addresses(&self.direct_addresses)?;
        check_addresses(&self.relayed_addresses)?;
        if self.direct_addresses.is_empty() && self.relayed_addresses.is_empty() {
            return Err(ContractError::Invalid("contact_card.addresses"));
        }
        Ok(())
    }
}

/// Invitation note body. The note slot is the invite id in lowercase hex.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvitationBody {
    /// Invite id. The note slot is this value in lowercase hex.
    pub invite_id: Hex32,
    /// Database the grant names.
    pub database_id: DatabaseId,
    /// Role on the ordinary grant.
    pub role: Role,
    /// Exact grant already published on the signed log.
    pub grant: GrantReference,
    /// Read key the invitee uses to attach the database.
    pub join: JoinMaterial,
    /// Owner's contact card at the time of the invitation.
    pub owner_card: ContactCardBody,
    /// Secret the owner made so the invitee can write back.
    pub invitee_secret: Secret,
}

impl InvitationBody {
    pub(crate) fn check(&self) -> Result<(), ContractError> {
        self.invitee_secret.check()?;
        self.join.read_key.check()?;
        self.owner_card.check()?;
        if self.invite_id == Hex32::ZERO
            || self.database_id == Hex32::ZERO
            || self.grant.entry_hash == Hex32::ZERO
        {
            return Err(ContractError::Invalid("invitation"));
        }
        Ok(())
    }
}

/// One note in a sender's bundle for one receiver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "note_type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Note {
    /// First-contact invitation. `slot` is the invite id.
    Invitation {
        /// Invite id in lowercase hex.
        slot: String,
        /// Exclusive end. At most 24 hours after the object's `issued_at_ms`.
        expires_at_ms: Millis,
        /// Invitation fields.
        body: InvitationBody,
    },
    /// Current dial card. `slot` is the device id.
    ContactCard {
        /// Device id in lowercase hex.
        slot: String,
        /// Exclusive end. At most 24 hours after the object's `issued_at_ms`.
        expires_at_ms: Millis,
        /// Card fields.
        body: ContactCardBody,
    },
}

impl Note {
    /// Slot string, unique inside one bundle.
    #[must_use]
    pub fn slot(&self) -> &str {
        match self {
            Self::Invitation { slot, .. } | Self::ContactCard { slot, .. } => slot,
        }
    }

    /// Note end time.
    #[must_use]
    pub fn expires_at_ms(&self) -> Millis {
        match self {
            Self::Invitation { expires_at_ms, .. } | Self::ContactCard { expires_at_ms, .. } => {
                *expires_at_ms
            }
        }
    }

    pub(crate) fn check_shape(&self) -> Result<(), ContractError> {
        if self.expires_at_ms().get() == 0 {
            return Err(ContractError::Invalid("note.expires"));
        }
        match self {
            Self::Invitation { slot, body, .. } => {
                body.check()?;
                require_slot(slot, &body.invite_id.to_hex())
            }
            Self::ContactCard { slot, body, .. } => {
                body.check()?;
                require_slot(slot, &body.device_id.to_hex())
            }
        }
    }

    pub(crate) fn check_window(&self, issued_at_ms: u64) -> Result<(), ContractError> {
        let Some(life) = self.expires_at_ms().get().checked_sub(issued_at_ms) else {
            return Err(ContractError::Invalid("note.lifetime"));
        };
        if life == 0 || life > MAX_NOTE_LIFETIME_MS {
            return Err(ContractError::Invalid("note.lifetime"));
        }
        Ok(())
    }

    pub(crate) fn bind_signer(&self, signer: NodeKey) -> Result<(), ContractError> {
        let card = match self {
            Self::Invitation { body, .. } => &body.owner_card,
            Self::ContactCard { body, .. } => body,
        };
        if card.node_key == signer {
            Ok(())
        } else {
            Err(ContractError::Invalid("note.signer"))
        }
    }

    pub(crate) fn is_live(&self, now_ms: u64) -> bool {
        self.expires_at_ms().get() > now_ms
    }
}

/// Every current note from one sender to one receiver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bundle {
    /// Notes from this sender. Empty bundles are not uploaded.
    pub notes: Vec<Note>,
}

impl StatementBody for Bundle {
    const DOMAIN: &'static str = BUNDLE_DOMAIN;

    fn check(&self) -> Result<(), ContractError> {
        if self.notes.is_empty() || self.notes.len() > MAX_NOTES {
            return Err(ContractError::Invalid("bundle.notes"));
        }
        for (index, note) in self.notes.iter().enumerate() {
            note.check_shape()?;
            if self.notes[..index]
                .iter()
                .any(|prior| prior.slot() == note.slot())
            {
                return Err(ContractError::Invalid("bundle.slots"));
            }
        }
        let value = serde_json::to_value(self).map_err(|_| ContractError::Encoding)?;
        let bytes =
            app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
        if bytes.len() > MAX_MAILBOX_OBJECT_BYTES {
            return Err(ContractError::Invalid("bundle.bytes"));
        }
        Ok(())
    }

    fn check_signer(&self, signer: NodeKey) -> Result<(), ContractError> {
        for note in &self.notes {
            note.bind_signer(signer)?;
        }
        Ok(())
    }
}

fn require_slot(slot: &str, expected: &str) -> Result<(), ContractError> {
    if slot == expected {
        Ok(())
    } else {
        Err(ContractError::Invalid("note.slot"))
    }
}

fn check_addresses(addresses: &[String]) -> Result<(), ContractError> {
    if addresses.len() > MAX_CARD_ADDRESSES
        || addresses.windows(2).any(|pair| pair[0] >= pair[1])
        || addresses.iter().any(|address| !multiaddr_ok(address))
    {
        return Err(ContractError::Invalid("contact_card.addresses"));
    }
    Ok(())
}

fn multiaddr_ok(address: &str) -> bool {
    (1..=MAX_ADDRESS_LEN).contains(&address.len())
        && address.starts_with('/')
        && !address.chars().any(char::is_control)
}

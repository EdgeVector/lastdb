//! Bundle notes: contact cards.

use serde::{Deserialize, Serialize};

use crate::signed::require_node_key;
use crate::{
    ContractError, DeviceId, Hex32, Millis, NodeKey, StatementBody, MAX_MAILBOX_OBJECT_BYTES,
    MAX_NOTE_LIFETIME_MS,
};

/// Signing domain for a mailbox [`Bundle`].
pub const BUNDLE_DOMAIN: &str = "lastdb-mailbox-bundle-v1";
/// Most notes in one bundle.
pub const MAX_NOTES: usize = 16;
/// Most direct or relayed addresses on one contact card.
pub const MAX_CARD_ADDRESSES: usize = 8;
const MAX_ADDRESS_LEN: usize = 1024;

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
        check_dial_addresses(
            &self.direct_addresses,
            &self.relayed_addresses,
            "contact_card.addresses",
        )?;
        Ok(())
    }
}

/// One note in a sender's bundle for one receiver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "note_type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Note {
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
            Self::ContactCard { slot, .. } => slot,
        }
    }

    /// Note end time.
    #[must_use]
    pub fn expires_at_ms(&self) -> Millis {
        match self {
            Self::ContactCard { expires_at_ms, .. } => *expires_at_ms,
        }
    }

    pub(crate) fn check_shape(&self) -> Result<(), ContractError> {
        if self.expires_at_ms().get() == 0 {
            return Err(ContractError::Invalid("note.expires"));
        }
        match self {
            Self::ContactCard { slot, body, .. } => {
                body.check()?;
                require_slot(slot, &body.device_id.to_hex())
            }
        }
    }

    pub(crate) fn check_window(&self, issued_at_ms: u64) -> Result<(), ContractError> {
        check_span(
            self.expires_at_ms().get(),
            issued_at_ms,
            MAX_NOTE_LIFETIME_MS,
            "note.lifetime",
        )
    }

    pub(crate) fn bind_signer(&self, signer: NodeKey) -> Result<(), ContractError> {
        let card = match self {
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

fn check_span(
    end_ms: u64,
    issued_at_ms: u64,
    cap_ms: u64,
    field: &'static str,
) -> Result<(), ContractError> {
    let Some(life) = end_ms.checked_sub(issued_at_ms) else {
        return Err(ContractError::Invalid(field));
    };
    if life == 0 || life > cap_ms {
        return Err(ContractError::Invalid(field));
    }
    Ok(())
}

fn require_slot(slot: &str, expected: &str) -> Result<(), ContractError> {
    if slot == expected {
        Ok(())
    } else {
        Err(ContractError::Invalid("note.slot"))
    }
}

pub(crate) fn check_dial_addresses(
    direct: &[String],
    relayed: &[String],
    field: &'static str,
) -> Result<(), ContractError> {
    if (direct.is_empty() && relayed.is_empty()) || !dial_list_ok(direct) || !dial_list_ok(relayed)
    {
        return Err(ContractError::Invalid(field));
    }
    Ok(())
}

fn dial_list_ok(addresses: &[String]) -> bool {
    addresses.len() <= MAX_CARD_ADDRESSES
        && !addresses.windows(2).any(|pair| pair[0] >= pair[1])
        && addresses.iter().all(|address| multiaddr_ok(address))
}

fn multiaddr_ok(address: &str) -> bool {
    (1..=MAX_ADDRESS_LEN).contains(&address.len())
        && address.starts_with('/')
        && !address.chars().any(char::is_control)
}

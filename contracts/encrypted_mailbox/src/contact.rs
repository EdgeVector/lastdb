//! A signed node contact link carrying its own 32-byte secret.
//!
//! This secret is not join material and does not name a mailbox address.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};

use crate::signed::require_node_key;
use crate::{
    require_x25519_key, ContractError, Hex32, NodeKey, Secret, Signed, StandaloneBody,
    StatementBody,
};

/// Text prefix of a contact link.
pub const CONTACT_LINK_PREFIX: &str = "lastdb-mailbox-contact-v1.";
/// Signing domain for [`NodeContact`].
pub const CONTACT_DOMAIN: &str = "lastdb-mailbox-contact-v1";
/// Longest display name, in Unicode scalars.
pub const MAX_DISPLAY_NAME_CHARS: usize = 80;
const MAX_LINK_BYTES: usize = 4096;

/// The signed contact inside a contact link.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeContact {
    /// Ed25519 node key. It must be the statement signer.
    pub node_key: NodeKey,
    /// X25519 encryption key, 32 raw bytes as lowercase hex.
    pub encryption_key: Hex32,
    /// Name shown with the key fingerprint.
    pub display_name: String,
    /// Fresh 32-byte contact link secret (not join material; does not name a mailbox address).
    pub secret: Secret,
}

impl StatementBody for NodeContact {
    const DOMAIN: &'static str = CONTACT_DOMAIN;

    fn check(&self) -> Result<(), ContractError> {
        require_node_key(self.node_key)?;
        require_x25519_key(self.encryption_key)?;
        self.secret.check()?;
        if !display_name_ok(&self.display_name) {
            return Err(ContractError::Invalid("contact"));
        }
        Ok(())
    }

    fn check_signer(&self, signer: NodeKey) -> Result<(), ContractError> {
        if self.node_key == signer {
            Ok(())
        } else {
            Err(ContractError::Invalid("contact.signer"))
        }
    }
}

impl StandaloneBody for NodeContact {}

/// Encode a verified contact as one pasteable link.
pub fn encode_contact_link(contact: &Signed<NodeContact>) -> Result<String, ContractError> {
    contact.verify()?;
    let bytes = contact.canonical_bytes()?;
    Ok(format!(
        "{CONTACT_LINK_PREFIX}{}",
        URL_SAFE_NO_PAD.encode(bytes)
    ))
}

/// Parse a contact link and verify the node's signature.
pub fn parse_contact_link(text: &str) -> Result<Signed<NodeContact>, ContractError> {
    let encoded = text
        .strip_prefix(CONTACT_LINK_PREFIX)
        .filter(|encoded| encoded.len() <= MAX_LINK_BYTES)
        .ok_or(ContractError::Invalid("contact_link"))?;
    let bytes = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| ContractError::Invalid("contact_link"))?;
    if URL_SAFE_NO_PAD.encode(&bytes) != encoded {
        return Err(ContractError::Invalid("contact_link"));
    }
    let contact: Signed<NodeContact> =
        serde_json::from_slice(&bytes).map_err(|_| ContractError::Invalid("contact_link"))?;
    contact.verify_opened(&bytes, "contact_link")?;
    Ok(contact)
}

pub(crate) fn display_name_ok(name: &str) -> bool {
    let count = name.chars().count();
    (1..=MAX_DISPLAY_NAME_CHARS).contains(&count) && !name.chars().any(char::is_control)
}

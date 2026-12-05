//! Signed expiring contact registration. A contact never grants data access.

use app_identity_crypto::VerifyingKey;
use serde::{Deserialize, Serialize};

use crate::{
    ContractError, DeviceId, Hex32, NodeKey, Scope, Signed, StatementBody, MAX_PAGE_ITEMS, U64,
};

/// Maximum ExeMem registration lifetime, independently capped by current read permission.
pub const MAX_CONTACT_LIFETIME_MS: u64 = 120_000;
/// Maximum transport addresses in one bounded contact.
pub const MAX_CONTACT_ADDRESSES: usize = 16;

/// Node-signed addresses; only ExeMem's separate registration lease makes them discoverable.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContactBody {
    /// One account/database/epoch, not an unrestricted directory entry.
    pub scope: Scope,
    /// Node signing this contact and later authenticating peer sessions.
    pub node_key: NodeKey,
    /// Physical-device identity, not a mutation-stream sequence.
    pub device_id: DeviceId,
    /// Node-generated fresh contact-session id.
    pub session_id: Hex32,
    /// Sorted unique authenticated-transport multiaddresses, parsed by the transport adapter.
    pub addresses: Vec<String>,
    /// Latest expiry the node permits; ExeMem may grant a shorter lease.
    pub not_after_ms: U64,
}

impl StatementBody for ContactBody {
    const DOMAIN: &'static str = "lastdb-r2-contact-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        crate::auth::verifying_node_key(self.node_key)?;
        if self.device_id == Hex32::ZERO
            || self.session_id == Hex32::ZERO
            || self.addresses.is_empty()
            || self.addresses.len() > MAX_CONTACT_ADDRESSES
            || self.not_after_ms.get() == 0
            || self.addresses.windows(2).any(|pair| pair[0] >= pair[1])
            || self.addresses.iter().any(|address| {
                address.is_empty()
                    || address.len() > 1024
                    || !address.starts_with('/')
                    || address.chars().any(char::is_control)
            })
        {
            return Err(ContractError::Invalid("discovery.contact"));
        }
        Ok(())
    }
}

/// ExeMem attests a bounded eligible contact, not a mutation or blanket connection grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContactLease {
    /// Exact namespace for directory access.
    pub scope: Scope,
    /// Digest of the exact node-signed ContactBody.
    pub contact_hash: Hex32,
    /// Service clock upper bound used for this lease decision.
    pub registered_at_upper_ms: U64,
    /// Exclusive lease end; also bounded by applicable current recipient permission.
    pub expires_at_ms: U64,
}

impl StatementBody for ContactLease {
    const DOMAIN: &'static str = "lastdb-r2-contact-lease-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        if self.contact_hash == Hex32::ZERO
            || self
                .expires_at_ms
                .get()
                .checked_sub(self.registered_at_upper_ms.get())
                .is_none_or(|duration| duration == 0 || duration > MAX_CONTACT_LIFETIME_MS)
        {
            return Err(ContractError::Invalid("discovery.lease"));
        }
        Ok(())
    }
}

/// Two separate signatures bind node ownership and the service's current discovery lease.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisteredContact {
    /// Original node-signed contact, unchanged by the service.
    pub contact: Signed<ContactBody>,
    /// ExeMem's capped registration attestation.
    pub lease: Signed<ContactLease>,
}

impl RegisteredContact {
    /// Check exact digest/scope/expiry binding. Current directory/data grants are separate.
    pub fn check(&self) -> Result<(), ContractError> {
        self.contact.body.check()?;
        self.lease.body.check()?;
        if self.contact.body.scope != self.lease.body.scope
            || self.contact.digest()? != self.lease.body.contact_hash
            || self.lease.body.expires_at_ms > self.contact.body.not_after_ms
        {
            return Err(ContractError::Invalid("discovery.registration"));
        }
        Ok(())
    }

    /// Verify both signatures and exclusive current-time expiry before using these addresses.
    pub fn verify(&self, issuer: &VerifyingKey, upper_now: U64) -> Result<(), ContractError> {
        self.check()?;
        self.contact.verify(&crate::auth::verifying_node_key(
            self.contact.body.node_key,
        )?)?;
        self.lease.verify(issuer)?;
        if upper_now >= self.lease.body.expires_at_ms {
            return Err(ContractError::Invalid("discovery.expired"));
        }
        Ok(())
    }
}

/// One permission-checked directory page. The runtime also applies the raw byte cap.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryPage {
    /// Scope independently authorized before returning this page.
    pub scope: Scope,
    /// Distinct contacts sorted by (node key, physical device, session).
    pub contacts: Vec<RegisteredContact>,
    /// Bound continuation token, or no further contact in this listing pass.
    pub next: Option<String>,
}

impl DiscoveryPage {
    /// Validate page order, count and registration bindings; signatures/time need verification.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        if self.contacts.len() > MAX_PAGE_ITEMS
            || self
                .next
                .as_ref()
                .is_some_and(|token| token.is_empty() || token.len() > 1024)
        {
            return Err(ContractError::Invalid("discovery.page"));
        }
        for contact in &self.contacts {
            contact.check()?;
            if contact.contact.body.scope != self.scope {
                return Err(ContractError::Invalid("discovery.page.scope"));
            }
        }
        if self
            .contacts
            .windows(2)
            .any(|pair| contact_order(&pair[0]) >= contact_order(&pair[1]))
        {
            return Err(ContractError::Invalid("discovery.page.order"));
        }
        Ok(())
    }
}

fn contact_order(contact: &RegisteredContact) -> (NodeKey, DeviceId, Hex32) {
    let body = &contact.contact.body;
    (body.node_key, body.device_id, body.session_id)
}

//! Phone calls for sharing a database, compiled only with the `embedded` feature.
//!
//! The app owns the invitation protocol. These calls are what it needs the node for:
//! the node key signs and seals mailbox objects, computes the pairwise contact
//! address, signs grants, mints the read link, and adds a received database. The
//! node's private key never leaves the core.

use crate::social::{listed, DatabaseInfo};
use crate::{FfiError, Node};

/// This node's mailbox identity.
#[derive(uniffi::Record)]
pub struct MailboxIdentity {
    /// Ed25519 node key, 64 lowercase hex characters. This is the contact code.
    pub node_key: String,
    /// X25519 key a sender seals to, 64 lowercase hex characters.
    pub encryption_key: String,
}

/// A mailbox object this node opened, with its verified statement.
#[derive(uniffi::Record)]
pub struct OpenedMailbox {
    /// The node key that signed the statement.
    pub signer: String,
    pub purpose: String,
    pub payload_json: String,
    /// The address in the sealed header.
    pub address: String,
}

/// A grant this node signed.
#[derive(uniffi::Record)]
pub struct SignedGrant {
    pub entry_hash: String,
    pub role: String,
    /// When access ends, milliseconds since the epoch.
    pub until_ms: u64,
}

/// One member whose grants are still in force.
#[derive(uniffi::Record)]
pub struct GrantMember {
    /// The member's node key, 64 lowercase hex characters.
    pub signer: String,
    pub role: String,
    /// The latest end among this member's grants of this role or stronger.
    pub until_ms: u64,
    pub period_ms: Option<u64>,
    pub renew_until_ms: Option<u64>,
}

/// Folded grants of one database. `any` is `read` while public read is in force.
#[derive(uniffi::Record)]
pub struct ListedGrants {
    pub members: Vec<GrantMember>,
    pub any: Option<String>,
    pub any_until_ms: Option<u64>,
    pub any_period_ms: Option<u64>,
    pub any_renew_until_ms: Option<u64>,
}

#[uniffi::export]
impl Node {
    /// Explicit, identity-bound registration on the LastDB Cloud relay this node was opened
    /// against. The account's plan decides what it may do, as for any other node.
    ///
    /// # Errors
    ///
    /// The relay is not a LastDB Cloud origin, a different connection, or a registration
    /// failure.
    pub fn connect_cloud(&self) -> Result<(), FfiError> {
        self.inner.connect_cloud().map_err(FfiError::node)
    }

    /// Explicit, identity-bound registration on the configured DEV relay.
    ///
    /// # Errors
    ///
    /// Missing DEV configuration, a different connection, or a registration failure.
    pub fn connect_dev(&self) -> Result<(), FfiError> {
        self.inner.connect_dev().map_err(FfiError::node)
    }

    /// This node's node key and mailbox encryption key.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn mailbox_identity(&self) -> Result<MailboxIdentity, FfiError> {
        self.inner
            .mailbox_identity()
            .map(|identity| MailboxIdentity {
                node_key: identity.node_key,
                encryption_key: identity.encryption_key,
            })
            .map_err(FfiError::node)
    }

    /// The pairwise mailbox address of `slot` between this node and a contact.
    ///
    /// # Errors
    ///
    /// The contact key is not a node key.
    pub fn contact_address(&self, contact_node_key: &str, slot: u64) -> Result<String, FfiError> {
        self.inner
            .contact_address(contact_node_key, slot)
            .map_err(FfiError::node)
    }

    /// Sign `payload_json` as `purpose` for `app`, and seal it to a contact at `address`.
    /// Keep the returned bytes: a retry uploads the same bytes.
    ///
    /// # Errors
    ///
    /// A key, the address, the purpose or the payload is invalid, or the object is too large.
    pub fn mailbox_seal(
        &self,
        app: &str,
        purpose: &str,
        payload_json: &str,
        recipient_node_key: &str,
        address: &str,
    ) -> Result<Vec<u8>, FfiError> {
        self.inner
            .mailbox_seal(app, purpose, payload_json, recipient_node_key, address)
            .map_err(FfiError::node)
    }

    /// Open an object sealed to this node for `app`, and verify its statement.
    ///
    /// # Errors
    ///
    /// The object is not for this node or this app, or its statement does not verify.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "UniFFI lifts the bytes of a Swift Data as Vec<u8>"
    )]
    pub fn mailbox_open(&self, app: &str, object: Vec<u8>) -> Result<OpenedMailbox, FfiError> {
        self.inner
            .mailbox_open(app, &object)
            .map(|opened| OpenedMailbox {
                signer: opened.signer,
                purpose: opened.purpose,
                payload_json: opened.payload_json,
                address: opened.address,
            })
            .map_err(FfiError::node)
    }

    /// Store an object at the address in its header. Write-once: other bytes at that
    /// address fail with `already_exists`.
    ///
    /// # Errors
    ///
    /// The address holds other bytes, or the relay refused.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "UniFFI lifts the bytes of a Swift Data as Vec<u8>"
    )]
    pub fn mailbox_put(&self, object: Vec<u8>) -> Result<(), FfiError> {
        self.inner.mailbox_put(&object).map_err(FfiError::node)
    }

    /// Register a one-use reply voucher as a paid DEV sender.
    ///
    /// # Errors
    ///
    /// The voucher, address or expiry is invalid, or the service refused registration.
    pub fn mailbox_register_voucher(
        &self,
        address: &str,
        voucher: &str,
        ends_at_ms: u64,
    ) -> Result<(), FfiError> {
        self.inner
            .mailbox_register_voucher(address, voucher, ends_at_ms)
            .map_err(FfiError::node)
    }

    /// Upload a sealed reply without billing the recipient.
    ///
    /// # Errors
    ///
    /// The voucher or object is invalid, or the service refused delivery.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "UniFFI lifts Swift Data as Vec<u8>"
    )]
    pub fn mailbox_put_with_voucher(&self, object: Vec<u8>, voucher: &str) -> Result<(), FfiError> {
        self.inner
            .mailbox_put_with_voucher(&object, voucher)
            .map_err(FfiError::node)
    }

    /// The object at `address`, or none.
    ///
    /// # Errors
    ///
    /// The address is invalid, or the relay refused.
    pub fn mailbox_get(&self, address: &str) -> Result<Option<Vec<u8>>, FfiError> {
        self.inner.mailbox_get(address).map_err(FfiError::node)
    }

    /// Grant `grantee_node_key` `role` in `database` for one period of `period_ms`.
    /// `grantee_node_key` is a 64-character lowercase hex node key, or `any` (public
    /// read, which only `read` can give). Access ends at the grant end. There is no
    /// revoke. For a grant that stays on until it is turned off, call
    /// [`Self::grant_renewing`]. To stop renewal, call [`Self::remove_member`].
    ///
    /// # Errors
    ///
    /// The grantee, role or period is invalid, or this node may not grant there.
    pub fn grant(
        &self,
        database: &str,
        grantee_node_key: &str,
        role: &str,
        period_ms: u64,
    ) -> Result<SignedGrant, FfiError> {
        self.inner
            .grant(database, grantee_node_key, role, period_ms)
            .map(signed)
            .map_err(FfiError::node)
    }

    /// Grant as [`Self::grant`], and ask owner devices to renew it while
    /// `renew_until_ms` is ahead. Public read that stays on until it is turned off
    /// uses grantee `any`, role `read`, a period, and a future renew-until.
    ///
    /// # Errors
    ///
    /// The grantee, role, period or renew-until is invalid, or this node may not grant there.
    pub fn grant_renewing(
        &self,
        database: &str,
        grantee_node_key: &str,
        role: &str,
        period_ms: u64,
        renew_until_ms: u64,
    ) -> Result<SignedGrant, FfiError> {
        self.inner
            .grant_renewing(database, grantee_node_key, role, period_ms, renew_until_ms)
            .map(signed)
            .map_err(FfiError::node)
    }

    /// Stop renewal of `grantee`'s newest grant. Access ends at the current grant
    /// end. `grantee` is a node key or `any`.
    ///
    /// # Errors
    ///
    /// The grantee is invalid, this grantee holds no grant, or this node may not grant there.
    pub fn remove_member(&self, database: &str, grantee: &str) -> Result<SignedGrant, FfiError> {
        self.inner
            .remove_member(database, grantee)
            .map(signed)
            .map_err(FfiError::node)
    }

    /// Members whose grants are in force, and public read while it is in force.
    ///
    /// # Errors
    ///
    /// The database is unknown, not enrolled, or not open.
    pub fn grants(&self, database: &str) -> Result<ListedGrants, FfiError> {
        self.inner
            .grants(database)
            .map(|listed| ListedGrants {
                members: listed
                    .members
                    .into_iter()
                    .map(|member| GrantMember {
                        signer: member.signer,
                        role: member.role,
                        until_ms: member.until_ms,
                        period_ms: member.period_ms,
                        renew_until_ms: member.renew_until_ms,
                    })
                    .collect(),
                any: listed.any,
                any_until_ms: listed.any_until_ms,
                any_period_ms: listed.any_period_ms,
                any_renew_until_ms: listed.any_renew_until_ms,
            })
            .map_err(FfiError::node)
    }

    /// The read link of `database`, for a contact this node granted.
    ///
    /// # Errors
    ///
    /// This node may not share the database.
    pub fn share_link(&self, database: &str) -> Result<String, FfiError> {
        self.inner.share_link(database).map_err(FfiError::node)
    }

    /// Add the database a received read link names, under `name`.
    ///
    /// # Errors
    ///
    /// The link or the name is invalid, or the store did not open.
    pub fn accept_link(&self, link: &str, name: &str) -> Result<DatabaseInfo, FfiError> {
        self.inner
            .accept_link(link, name)
            .map(listed)
            .map_err(FfiError::node)
    }

    /// The role this node holds in `database` now: `read`, `submit`, `write`, or none.
    ///
    /// # Errors
    ///
    /// The database is not open.
    pub fn database_role(&self, database: &str) -> Result<Option<String>, FfiError> {
        self.inner.role(database).map_err(FfiError::node)
    }
}

fn signed(grant: lastdb_node::embedded::SignedGrant) -> SignedGrant {
    SignedGrant {
        entry_hash: grant.entry_hash,
        role: grant.role,
        until_ms: grant.until_ms,
    }
}

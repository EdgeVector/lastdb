//! ShareLink fields a public direct-R2 reader needs.

use app_identity_crypto::VerifyingKey;
use mutation_log::NodeKey;
use zeroize::Zeroizing;

use crate::host::owned::ReadKey;
use crate::host::Host;
use crate::share_link::{self, OpenedLink};

/// Verified public-read link for one direct-R2 database.
#[derive(Clone)]
pub(in crate::log_sync) struct PublicLink {
    pub database_id: String,
    pub owner_hex: String,
    pub owner: VerifyingKey,
    pub locator: String,
    pub content_key: Zeroizing<[u8; 32]>,
    /// Relay named by the link: B2 attachment traffic only.
    pub attachment_relay: String,
}

impl PublicLink {
    /// Build from an opened ShareLink that carries `owner_locator`.
    ///
    /// # Errors
    /// Refuses a relay-only link or malformed owner / locator / key material.
    pub(in crate::log_sync) fn from_opened(opened: &OpenedLink) -> Result<Self, String> {
        let locator = opened
            .owner_locator()
            .ok_or("direct R2 public read requires owner_locator")?
            .to_owned();
        if relay_protocol::decode_hex32(&locator).is_none() {
            return Err("direct R2 owner_locator is not 64 lowercase hex digits".into());
        }
        let owner_hex = opened.owner_hex().to_owned();
        let owner_bytes =
            relay_protocol::decode_hex32(&owner_hex).ok_or("direct R2 owner key is invalid")?;
        let owner =
            VerifyingKey::from_bytes(&owner_bytes).map_err(|_| "direct R2 owner key is invalid")?;
        let attachment_relay = opened.relay_url();
        if !portable_formats::share_link::relay_is_valid(&attachment_relay) {
            return Err("direct R2 public read link names an invalid attachment relay".into());
        }
        Ok(Self {
            database_id: opened.database_id().to_owned(),
            owner_hex,
            owner,
            locator,
            content_key: Zeroizing::new(*opened.content_key()),
            attachment_relay,
        })
    }

    /// Resolve the stored Given link for `database_id` when it is direct-R2.
    ///
    /// # Errors
    /// Refuses a missing row, a derived key, or a malformed / relay-only link.
    pub(in crate::log_sync) fn from_registry(
        host: &Host,
        database_id: &str,
    ) -> Result<Self, String> {
        let row = host
            .owned
            .row_of(database_id)
            .ok_or("database is not registered")?;
        let ReadKey::Given { link, owner, key } = &row.read_key else {
            return Err("direct R2 public read requires a received share link".into());
        };
        let opened = share_link::open(link).map_err(str::to_owned)?;
        if opened.database_id() != database_id || opened.owner_hex() != owner {
            return Err("stored share link does not match the registry row".into());
        }
        let expected = fold_db::hex::hex_lower(opened.content_key());
        if expected != *key {
            return Err("stored share link content key does not match the registry row".into());
        }
        Self::from_opened(&opened)
    }

    pub(in crate::log_sync) fn owner_node(&self) -> Result<NodeKey, String> {
        NodeKey::from_hex(&self.owner_hex).map_err(|_| "direct R2 owner key is invalid".into())
    }
}

/// Whether the registry row is a Given share whose link carries `owner_locator`.
#[must_use]
pub(in crate::log_sync) fn is_given_direct_r2(host: &Host, database_id: &str) -> bool {
    let Some(row) = host.owned.row_of(database_id) else {
        return false;
    };
    let ReadKey::Given { link, .. } = &row.read_key else {
        return false;
    };
    share_link::open(link)
        .ok()
        .is_some_and(|opened| opened.is_direct_r2())
}

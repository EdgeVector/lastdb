//! The link of a received database whose files are in R2.

use app_identity_crypto::VerifyingKey;
use mutation_log::NodeKey;
use zeroize::Zeroizing;

use crate::host::owned::ReadKey;
use crate::host::Host;
use crate::log_sync::direct_r2::reader::Source;
use crate::log_sync::direct_r2::DirectRead;
use crate::share_link::{self, OpenedLink};

/// Verified link of one received direct-R2 database.
#[derive(Clone)]
pub(in crate::log_sync) struct DirectLink {
    pub database_id: String,
    pub owner: VerifyingKey,
    pub locator: String,
    pub content_key: Zeroizing<[u8; 32]>,
    /// Relay named by the link: B2 attachment traffic only.
    pub attachment_relay: String,
}

impl DirectLink {
    /// Build from an opened ShareLink that carries `owner_locator`.
    ///
    /// # Errors
    /// Refuses a relay-only link or malformed owner / locator / key material.
    pub(in crate::log_sync) fn from_opened(opened: &OpenedLink) -> Result<Self, String> {
        let locator = opened
            .owner_locator()
            .ok_or("direct R2 share link is missing an owner locator")?
            .to_owned();
        if relay_protocol::decode_hex32(&locator).is_none() {
            return Err("direct R2 owner_locator is not 64 lowercase hex digits".into());
        }
        let owner_bytes = relay_protocol::decode_hex32(opened.owner_hex())
            .ok_or("direct R2 owner key is invalid")?;
        let owner =
            VerifyingKey::from_bytes(&owner_bytes).map_err(|_| "direct R2 owner key is invalid")?;
        let attachment_relay = opened.relay_url();
        if !portable_formats::share_link::relay_is_valid(&attachment_relay) {
            return Err("direct R2 share link names an invalid attachment relay".into());
        }
        Ok(Self {
            database_id: opened.database_id().to_owned(),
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
            return Err("direct R2 requires a received share link".into());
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

    pub(in crate::log_sync) fn owner_node(&self) -> NodeKey {
        NodeKey::from_bytes(self.owner.to_bytes())
    }

    /// Where a reader finds this database, and the key that opens it.
    pub(in crate::log_sync) fn source<'a>(&'a self, read: &'a DirectRead) -> Source<'a> {
        self.source_at(read, None)
    }

    /// Where a reader finds this database under an active snapshot prefix.
    pub(in crate::log_sync) fn source_at<'a>(
        &'a self,
        read: &'a DirectRead,
        prefix: Option<&'a str>,
    ) -> Source<'a> {
        Source {
            read,
            locator: &self.locator,
            prefix,
            key: &self.content_key,
            attachment_relay: &self.attachment_relay,
        }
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

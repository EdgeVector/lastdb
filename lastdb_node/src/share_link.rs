//! Open read link (share link v2, `portable_formats::share_link`).
//!
//! The token is opaque, not a URL. The content key must not land in a query
//! string, a browser history, or a proxy log. The node does not read the
//! share settings when it makes the token. Minting is local: the token names
//! the relay that serves the database, the owner and the owner's stream; there
//! is no LastDB Cloud blob/bytes round-trip.
//! A sharing app may wrap this token inside its own consent code; LastDB Cloud and the relay
//! only see signed grant entries on the chain.
//! A mint confirms local authority and connection metadata. Cloud payment,
//! grant publication and delivery are confirmed by their own operations.

use lastdb_cloud_api::scalar::AccountId;
use portable_formats::share_link::{LinkError, ShareLink};
use zeroize::Zeroizing;

use crate::cloud::load_verified_cloud_credentials;
use crate::host::databases::{Database, KeySource};
use crate::host::owned;
use crate::host::Host;

/// A database has one read key: there is no key rotation, so every link names epoch 0.
const KEY_EPOCH: u64 = 0;

/// The text of a link of a newer version.
pub(crate) const TOO_NEW: &str = "this link needs a newer LastDB; update the app";
/// The text of a link that cannot be used.
pub(crate) const INVALID: &str = "invalid link";

/// An opened link. The content key is cleared when it leaves memory.
pub(crate) struct OpenedLink(ShareLink);

impl OpenedLink {
    /// The relay to read the database from: `LASTDB_RELAY_URL` when it is set, else the
    /// relay the link names.
    pub(crate) fn relay_url(&self) -> String {
        crate::cloud::explicit_relay_url().unwrap_or_else(|| self.0.relay.clone())
    }

    /// The relay the link names.
    pub(crate) fn relay(&self) -> &str {
        &self.0.relay
    }

    pub(crate) fn database_id(&self) -> &str {
        &self.0.database
    }

    pub(crate) fn owner_hex(&self) -> &str {
        &self.0.owner
    }

    pub(crate) fn content_key(&self) -> &[u8; 32] {
        &self.0.content_key
    }

    /// Opaque direct-R2 owner prefix when this link names a direct-R2 database.
    #[cfg(feature = "direct-r2-dev")]
    pub(crate) fn owner_locator(&self) -> Option<&str> {
        self.0.owner_locator.as_deref()
    }

    /// Whether this link carries a direct-R2 `owner_locator`.
    #[must_use]
    pub(crate) fn is_direct_r2(&self) -> bool {
        self.0.is_direct_r2()
    }
}

pub(crate) struct IssueError {
    code: lastdb_api::ErrorCode,
    message: &'static str,
    /// Saved credentials could not be opened. The caller classifies enrollment.
    cloud_connection: bool,
}

impl IssueError {
    const fn invalid(message: &'static str) -> Self {
        Self {
            code: lastdb_api::ErrorCode::InvalidRequest,
            message,
            cloud_connection: false,
        }
    }

    const fn unavailable(message: &'static str) -> Self {
        Self {
            code: lastdb_api::ErrorCode::Busy,
            message,
            cloud_connection: false,
        }
    }

    const fn cloud_connection() -> Self {
        Self {
            code: lastdb_api::ErrorCode::Busy,
            message: "cloud connection is unavailable",
            cloud_connection: true,
        }
    }

    pub(crate) fn is_cloud_connection(&self) -> bool {
        self.cloud_connection
    }

    /// The contract code and the text a request gets.
    pub(crate) fn code(&self) -> (lastdb_api::ErrorCode, &'static str) {
        (self.code, self.message)
    }
}

/// The key that seals the content of `database`, as a link carries it. It is decided from
/// where the keys of the database come from, which its table entry holds.
fn content_key(host: &Host, database: &Database) -> Result<Zeroizing<[u8; 32]>, IssueError> {
    match &database.keys {
        KeySource::SeedAndId => {
            let seed = Zeroizing::new(host.keypair.secret_key_bytes());
            owned::content_encryption_key(&seed, &database.id)
                .map_err(|_| IssueError::unavailable("database content key is unavailable"))
        }
        KeySource::Link { key, .. } => Ok(key.clone()),
    }
}

/// The relay the link names: the one this node reads and writes `database` through.
/// A hosted relay is named only after the saved connection is verified against this home's
/// identity; a local development relay needs no saved connection.
fn link_relay(host: &Host, database: &Database) -> Result<String, IssueError> {
    if !host.is_local_dev_relay() {
        let account_id = AccountId::try_from(host.user_hash.clone())
            .map_err(|_| IssueError::unavailable("node account id is unavailable"))?;
        let creds = match load_verified_cloud_credentials(&host.home) {
            Ok(Some(creds)) => creds,
            Ok(None) => return Err(IssueError::cloud_connection()),
            Err(error) => {
                tracing::warn!(target: "lastdbd::log_sync", %error, "open read link is unavailable");
                return Err(IssueError::cloud_connection());
            }
        };
        if let Some(conn) = &creds.connection {
            if conn.account_id != account_id {
                return Err(IssueError::unavailable(
                    "saved cloud connection account does not match this home's identity",
                ));
            }
        }
    }
    let relay = database_relay(host, database).ok_or_else(IssueError::cloud_connection)?;
    let relay = relay.trim().trim_end_matches('/').to_owned();
    if !portable_formats::share_link::relay_is_valid(&relay) {
        return Err(IssueError::unavailable(
            "this node's relay cannot be named in a link",
        ));
    }
    Ok(relay)
}

/// The relay this node uses for `database`: its own relay for a database its seed derives;
/// for a received one, the relay its registry row keeps, else the one its link names.
/// Direct-R2 homes name the enrolled DEV admission origin (attachments + signing).
fn database_relay(host: &Host, database: &Database) -> Option<String> {
    if matches!(database.keys, KeySource::SeedAndId) {
        if host.direct_r2 {
            return crate::cloud::load_verified_cloud_credentials(&host.home)
                .ok()
                .flatten()
                .map(|creds| creds.api_url.trim_end_matches('/').to_owned());
        }
        return host.relay_base_url();
    }
    if let Some(url) = host
        .relay_url_override
        .clone()
        .or_else(crate::cloud::explicit_relay_url)
    {
        return Some(url);
    }
    let row = host.owned.row_of(&database.id)?;
    if let Some(relay) = row.relay.filter(|relay| !relay.trim().is_empty()) {
        return Some(relay);
    }
    match &row.read_key {
        owned::ReadKey::Given { link, .. } => open(link).ok().map(|opened| opened.0.relay.clone()),
        owned::ReadKey::Derived => host.relay_base_url(),
    }
}

/// Mint the token from this owner's database and identity.
pub(crate) fn issue(host: &Host, database: &Database) -> Result<String, IssueError> {
    let relay = link_relay(host, database)?;
    let owner = fold_db::hex::hex_lower(host.keypair.public_key_bytes());
    let stream = crate::device_identity::device_id(&host.home)
        .map_err(|_| IssueError::unavailable("device id is unavailable"))?
        .to_hex();
    let content = content_key(host, database)?;
    #[cfg(feature = "direct-r2-dev")]
    let owner_locator = if host.direct_r2 {
        let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
        Some(cloud_log_storage::owner_locator(&seed))
    } else {
        None
    };
    #[cfg(not(feature = "direct-r2-dev"))]
    let owner_locator = None;
    let link = ShareLink {
        relay,
        database: database.id.clone(),
        owner,
        owner_locator,
        stream,
        key_epoch: KEY_EPOCH,
        content_key: *content,
    };
    link.encode()
        .map(|token| String::clone(&token))
        .map_err(|_| IssueError::invalid(INVALID))
}

/// Open a link. The error is the text a request gets: [`TOO_NEW`] for a newer version,
/// [`INVALID`] otherwise.
pub(crate) fn open(token: &str) -> Result<OpenedLink, &'static str> {
    ShareLink::decode(token)
        .map(OpenedLink)
        .map_err(|error| match error {
            LinkError::TooNew(_) => TOO_NEW,
            LinkError::Invalid => INVALID,
        })
}

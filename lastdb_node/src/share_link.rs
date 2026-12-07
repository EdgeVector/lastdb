//! Open read link.
//!
//! The token is opaque, not a URL. The content key must not land in a query
//! string, a browser history, or a proxy log. The node does not read the
//! share settings when it makes the token. Minting is local: saved credentials
//! supply environment and account id. There is no LastDB Cloud blob/bytes round-trip.
//! People wraps this token inside a hand-off consent code; LastDB Cloud and the relay
//! only see signed grant entries on the chain.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cloud_backup_protocol::v2::share_access::ShareEnvironment;
use cloud_backup_protocol::{canonical_bytes, AccountId, CloudScope, DecimalU64, Digest, Id};
use serde::{Deserialize, Serialize};
use zeroize::Zeroize;

use crate::cloud::load_verified_cloud_credentials;
use crate::host::databases::{Database, KeySource};
use crate::host::owned;
use crate::host::Host;

const PREFIX: &str = disk_format::crypto::SHARE_LINK_PREFIX;
const MAX_TOKEN: usize = 2048;

pub(crate) struct OpenedLink {
    environment: ShareEnvironment,
    scope: CloudScope,
    database_id: Id,
    publisher: Digest,
    /// Publisher device stream the receiver must `log.read` from seq 1.
    device_id: Digest,
    content_key: [u8; 32],
}

impl OpenedLink {
    pub(crate) const fn environment(&self) -> crate::profile::endpoints::Environment {
        match self.environment {
            ShareEnvironment::Prod => crate::profile::endpoints::Environment::Prod,
            ShareEnvironment::Dev => crate::profile::endpoints::Environment::Dev,
        }
    }

    pub(crate) fn relay_url(&self) -> String {
        if let Some(explicit) = crate::cloud::explicit_relay_url() {
            return explicit;
        }
        crate::profile::endpoints::cloud_api_url_for(self.environment()).to_owned()
    }

    pub(crate) fn database_id(&self) -> &str {
        self.database_id.as_str()
    }

    pub(crate) fn publisher_hex(&self) -> &str {
        self.publisher.as_str()
    }

    pub(crate) fn content_key(&self) -> &[u8; 32] {
        &self.content_key
    }
}

impl Drop for OpenedLink {
    fn drop(&mut self) {
        self.content_key.zeroize();
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    version: u8,
    environment: ShareEnvironment,
    scope: CloudScope,
    database: Id,
    publisher: Digest,
    /// Publisher `device_id` (Hex32) for the birth/grant stream.
    device_id: Digest,
    content_key: Digest,
}

pub(crate) struct IssueError {
    status: u16,
    message: &'static str,
    /// Saved credentials could not be opened. The caller classifies enrollment.
    cloud_connection: bool,
}

impl IssueError {
    const fn invalid(message: &'static str) -> Self {
        Self {
            status: 400,
            message,
            cloud_connection: false,
        }
    }

    const fn unavailable(message: &'static str) -> Self {
        Self {
            status: 503,
            message,
            cloud_connection: false,
        }
    }

    const fn cloud_connection() -> Self {
        Self {
            status: 503,
            message: "cloud connection is unavailable",
            cloud_connection: true,
        }
    }

    pub(crate) fn is_cloud_connection(&self) -> bool {
        self.cloud_connection
    }

    pub(crate) fn status(&self) -> (u16, &'static str) {
        (self.status, self.message)
    }
}

/// The key that seals the content of `database`, as a link carries it. It is decided from
/// where the keys of the database come from, which its table entry holds.
fn content_key(
    host: &Host,
    database: &Database,
) -> Result<zeroize::Zeroizing<[u8; 32]>, IssueError> {
    match &database.keys {
        KeySource::SeedAndId => {
            let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
            owned::content_encryption_key(&seed, &database.id)
                .map_err(|_| IssueError::unavailable("database content key is unavailable"))
        }
        KeySource::Link { key, .. } => Ok(key.clone()),
    }
}

/// Local development uses the development environment on the existing wire format.
/// Hosted links still verify the saved connection against this home's identity.
fn link_environment(host: &Host, account_id: &AccountId) -> Result<ShareEnvironment, IssueError> {
    if crate::cloud::local_development_relay() {
        return Ok(ShareEnvironment::Dev);
    }
    let creds = match load_verified_cloud_credentials(&host.home) {
        Ok(Some(creds)) => creds,
        Ok(None) => return Err(IssueError::cloud_connection()),
        Err(error) => {
            tracing::warn!(target: "lastdbd::log_sync", %error, "open read link is unavailable");
            return Err(IssueError::cloud_connection());
        }
    };
    if let Some(conn) = &creds.connection {
        if &conn.account_id != account_id {
            return Err(IssueError::unavailable(
                "saved cloud connection account does not match this home's identity",
            ));
        }
    }
    ShareEnvironment::parse(creds.env.as_str())
        .map_err(|_| IssueError::unavailable("saved cloud environment is not a share environment"))
}

/// Mint the token from this publisher's database and identity.
pub(crate) fn issue(host: &Host, database: &Database) -> Result<String, IssueError> {
    let account_id = AccountId::try_from(host.user_hash.clone())
        .map_err(|_| IssueError::unavailable("node account id is unavailable"))?;
    let environment = link_environment(host, &account_id)?;
    let publisher = Digest::try_from(fold_db::hex::hex_lower(host.keypair.public_key_bytes()))
        .map_err(|_| IssueError::unavailable("node key is not a publisher key"))?;
    let device = crate::device_identity::device_id(&host.home)
        .map_err(|_| IssueError::unavailable("device id is unavailable"))?;
    let device_id = Digest::try_from(device.to_hex())
        .map_err(|_| IssueError::unavailable("device id is not hex32"))?;
    let content = content_key(host, database)?;
    let database_id =
        Id::try_from(database.id.clone()).map_err(|_| IssueError::invalid("database id"))?;
    // Phase 2 open tokens carry account identity only. Generation is not fetched
    // from LastDB Cloud; zero matches the local signed-log publisher scope.
    let scope = CloudScope {
        account_id,
        account_generation: DecimalU64::new(0),
    };
    encode(&OpenedLink {
        environment,
        scope,
        database_id,
        publisher,
        device_id,
        content_key: *content,
    })
    .map_err(IssueError::invalid)
}

pub(crate) fn encode_mailbox_join(
    env: crate::profile::endpoints::Environment,
    owner: encrypted_mailbox::NodeKey,
    database_id: encrypted_mailbox::DatabaseId,
    read_key: &[u8; 32],
) -> Result<zeroize::Zeroizing<String>, &'static str> {
    use sha2::Digest as _;
    let environment = ShareEnvironment::parse(env.as_str()).map_err(|_| "invalid link")?;
    let account_hex = fold_db::hex::hex_lower(&sha2::Sha256::digest(owner.as_bytes())[..16]);
    let account_id = AccountId::try_from(account_hex).map_err(|_| "invalid link")?;
    let publisher = Digest::try_from(owner.to_hex()).map_err(|_| "invalid link")?;
    let device_id = Digest::try_from("0".repeat(64)).map_err(|_| "invalid link")?;
    let database_id = Id::try_from(database_id.to_hex()).map_err(|_| "invalid link")?;
    let scope = CloudScope {
        account_id,
        account_generation: DecimalU64::new(0),
    };
    encode(&OpenedLink {
        environment,
        scope,
        database_id,
        publisher,
        device_id,
        content_key: *read_key,
    })
    .map(zeroize::Zeroizing::new)
}

pub(crate) fn encode(opened: &OpenedLink) -> Result<String, &'static str> {
    let bytes =
        zeroize::Zeroizing::new(canonical_bytes(&payload(opened)?).map_err(|_| "invalid link")?);
    let token = format!("{PREFIX}{}", URL_SAFE_NO_PAD.encode(&*bytes));
    if token.len() > MAX_TOKEN {
        return Err("invalid link");
    }
    Ok(token)
}

pub(crate) fn open(token: &str) -> Result<OpenedLink, &'static str> {
    let raw = zeroize::Zeroizing::new(decode_token(token)?);
    let payload: Payload = serde_json::from_slice(&raw).map_err(|_| "invalid link")?;
    if payload.version != 1 {
        return Err("invalid link");
    }
    let again = zeroize::Zeroizing::new(canonical_bytes(&payload).map_err(|_| "invalid link")?);
    if *again != *raw {
        return Err("invalid link");
    }
    let content_key =
        fold_db::hex::hex_decode_array::<32>(payload.content_key.as_str()).ok_or("invalid link")?;
    if content_key == [0; 32] {
        return Err("invalid link");
    }
    Ok(OpenedLink {
        environment: payload.environment,
        scope: payload.scope,
        database_id: payload.database,
        publisher: payload.publisher,
        device_id: payload.device_id,
        content_key,
    })
}

fn payload(opened: &OpenedLink) -> Result<Payload, &'static str> {
    if opened.content_key == [0; 32] {
        return Err("invalid link");
    }
    Ok(Payload {
        version: 1,
        environment: opened.environment,
        scope: opened.scope.clone(),
        database: opened.database_id.clone(),
        publisher: opened.publisher.clone(),
        device_id: opened.device_id.clone(),
        content_key: Digest::try_from(fold_db::hex::hex_lower(opened.content_key))
            .map_err(|_| "invalid link")?,
    })
}

fn decode_token(token: &str) -> Result<Vec<u8>, &'static str> {
    let Some(body) = token.strip_prefix(PREFIX) else {
        return Err("invalid link");
    };
    if token.len() > MAX_TOKEN
        || body.is_empty()
        || !body
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err("invalid link");
    }
    URL_SAFE_NO_PAD.decode(body).map_err(|_| "invalid link")
}

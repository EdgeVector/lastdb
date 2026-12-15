//! Account identity, saved cloud/developer credentials, and explicit backup enrollment.
mod enrollment;

pub use enrollment::{
    account_from_phrase, app_publisher_signing_key, canonical_backup_endpoint,
    encode_connected_credentials, install_usage_credentials_resolver,
    load_verified_cloud_credentials, pin_environment_from_home, recovery_device_id,
    register_native_device, seed_from_phrase, VerifiedHomeCredentials,
};

use crate::offline_home::read_private_named;
use crate::profile::endpoints::{environment_for_cloud_api_url, Environment};
use disk_format::dto_home::{SavedCloudConnectionFile, SavedCloudCredentialsFile};
use lastdb_cloud_api::scalar::{AccountId, Id};
use rustix::fs::{self as rfs, AtFlags, Mode, OFlags};
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use zeroize::{Zeroize as _, Zeroizing};

pub const CLOUD_CREDENTIALS_FILE: &str = disk_format::layout::CLOUD_CREDENTIALS_FILE;
pub const DEVELOPER_API_KEY_FILE: &str = disk_format::layout::DEVELOPER_API_KEY_FILE;
/// Largest saved credential file this home reads.
const CONTROL_JSON_MAX_BYTES: u64 = 256 * 1024;
pub const PAYMENT_REQUIRED_MESSAGE: &str =
    "active paid cloud subscription required — run 'lastdb cloud payment checkout' first";

/// What a person reads for a LastDB Cloud API reply that is not the route's success type.
///
/// The decision is the closed refusal code. The refusal's own text is shown, never matched.
#[must_use]
pub fn describe_cloud_refusal(
    label: &str,
    refusal: &lastdb_cloud_api::decode::CloudReplyError,
) -> String {
    use lastdb_cloud_api::decode::CloudReplyError;
    use lastdb_cloud_api::error::CloudErrorCode;
    match refusal {
        CloudReplyError::Shape => format!("{label} response had unexpected shape"),
        CloudReplyError::Undeclared { status } => {
            format!("{label} failed with HTTP status {status}")
        }
        CloudReplyError::Refused { status, error } => match error.code {
            CloudErrorCode::AuthFailed => format!(
                "cloud API key was rejected (HTTP {status}) — reconnect this home with 'lastdb cloud connect'"
            ),
            CloudErrorCode::PaidAccountRequired => {
                format!("{label} failed (HTTP {status}): {PAYMENT_REQUIRED_MESSAGE}")
            }
            code => error.text().map_or_else(
                || format!("{label} failed ({code}, HTTP {status})"),
                |text| format!("{label} failed ({code}, HTTP {status}): {text}"),
            ),
        },
    }
}

/// The relay that `LASTDB_RELAY_URL` names, if it names one.
#[must_use]
pub fn explicit_relay_url() -> Option<String> {
    let url = std::env::var("LASTDB_RELAY_URL").ok()?;
    let trimmed = url.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// True when `raw` is an `http://` URL targeting a loopback address or `localhost`.
pub(crate) fn is_loopback_http_url(raw: &str) -> bool {
    reqwest::Url::parse(raw).is_ok_and(|url| {
        url.scheme() == "http"
            && url.host_str().is_some_and(|host| {
                host.eq_ignore_ascii_case("localhost")
                    || host
                        .trim_matches(['[', ']'])
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            })
    })
}

/// Validate and normalize an explicit relay URL supplied to an embedded node or restore.
///
/// Accepts `https://` URLs and loopback `http://` URLs (`127.0.0.1`, `[::1]`, `localhost`).
/// Rejects NUL bytes, control characters, credentials, and other schemes.
///
/// # Errors
///
/// The URL is empty, malformed, contains control characters, or uses a disallowed scheme.
pub fn validate_relay_url(raw: &str) -> Result<String, String> {
    if raw.chars().any(|c| c == '\0' || c.is_control()) {
        return Err("relay_url contains control characters".into());
    }
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err("relay_url is empty".into());
    }
    let parsed = reqwest::Url::parse(trimmed).map_err(|_| "relay_url is not a valid URL")?;
    if parsed.host_str().is_none() {
        return Err("relay_url must include a host".into());
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("relay_url must not contain credentials".into());
    }
    match parsed.scheme() {
        "https" => Ok(trimmed.to_owned()),
        "http" if is_loopback_http_url(trimmed) => Ok(trimmed.to_owned()),
        "http" => Err("relay_url must use https:// (http:// is allowed only on loopback)".into()),
        _ => Err("relay_url must use https:// (or http:// on loopback)".into()),
    }
}

/// The SDK explicitly selects a literal loopback relay for isolated developer nodes.
pub(crate) fn local_development_relay() -> bool {
    std::env::var("LASTDB_DEV_LOCAL_RELAY").as_deref() == Ok("1")
        && explicit_relay_url()
            .and_then(|url| {
                url.strip_prefix("http://")?
                    .parse::<std::net::SocketAddr>()
                    .ok()
            })
            .is_some_and(|addr| addr.ip().is_loopback() && addr.port() != 0)
}

/// The relay this node syncs with, if any.
///
/// `LASTDB_RELAY_URL` names a relay explicitly, for a reference relay or a
/// deploy under test. Otherwise a node with saved cloud credentials uses the
/// LastDB Cloud API it is connected to, which serves the relay protocol. A node with
/// neither has no relay, and the sync loop idles without erroring.
///
/// A home that has a relay captures every write of its personal database into
/// the spool of accepted writes, which is the queue the sync loop drains. A home
/// with no relay captures nothing, so no spool fills that nothing sends.
#[must_use]
pub fn relay_base_url(home: &Path) -> Option<String> {
    if let Some(url) = explicit_relay_url() {
        return Some(url);
    }
    match load_saved_credentials(home) {
        Ok(Some(saved)) => {
            let url = saved.api_url.trim().trim_end_matches('/');
            (!url.is_empty()).then(|| url.to_owned())
        }
        _ => None,
    }
}

/// Saved relay base URL when `home` holds cloud credentials matching `env`.
#[must_use]
pub(crate) fn saved_relay_url_for_environment(home: &Path, env: Environment) -> Option<String> {
    load_saved_credentials(home)
        .ok()
        .flatten()
        .filter(|saved| saved.environment() == Some(env))
        .and_then(|saved| {
            let url = saved.api_url.trim().trim_end_matches('/');
            (!url.is_empty()).then(|| url.to_owned())
        })
}

pub struct SavedCredentials {
    pub api_url: String,
    pub api_key: Zeroizing<String>,
    pub connection: Option<SavedConnection>,
}

#[derive(Clone, PartialEq)]
pub struct SavedConnection {
    pub account_id: AccountId,
    pub source_home: Id,
    pub environment: String,
    pub endpoint: String,
}

impl SavedCredentials {
    pub fn new(api_url: impl Into<String>, api_key: String) -> Self {
        Self {
            api_url: api_url.into(),
            api_key: Zeroizing::new(api_key),
            connection: None,
        }
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        let SavedCloudCredentialsFile {
            api_url,
            api_key,
            connection,
        } = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        let connection = connection
            .map(
                |SavedCloudConnectionFile {
                     account_id,
                     source_home,
                     environment,
                     endpoint,
                 }| {
                    Ok::<_, String>(SavedConnection {
                        account_id: AccountId::try_from(account_id).map_err(|e| e.to_string())?,
                        source_home: Id::try_from(source_home).map_err(|e| e.to_string())?,
                        environment,
                        endpoint,
                    })
                },
            )
            .transpose()?;
        Ok(Self {
            api_url,
            api_key: Zeroizing::new(api_key),
            connection,
        })
    }

    pub fn to_json(&self) -> serde_json::Result<Zeroizing<Vec<u8>>> {
        let Self {
            api_url,
            api_key,
            connection,
        } = self;
        let mut wire = SavedCloudCredentialsFile {
            api_url: api_url.clone(),
            api_key: api_key.as_str().to_owned(),
            connection: connection.as_ref().map(
                |SavedConnection {
                     account_id,
                     source_home,
                     environment,
                     endpoint,
                 }| SavedCloudConnectionFile {
                    account_id: account_id.as_str().to_owned(),
                    source_home: source_home.as_str().to_owned(),
                    environment: environment.clone(),
                    endpoint: endpoint.clone(),
                },
            ),
        };
        let encoded = serde_json::to_vec(&wire).map(Zeroizing::new);
        wire.api_key.zeroize();
        encoded
    }

    #[must_use]
    pub(crate) fn environment(&self) -> Option<Environment> {
        environment_for_cloud_api_url(&self.api_url).or_else(|| {
            self.connection
                .as_ref()
                .and_then(|c| match c.environment.as_str() {
                    "dev" => Some(Environment::Dev),
                    "prod" => Some(Environment::Prod),
                    _ => None,
                })
        })
    }
}

pub fn saved_cloud_environment(home: &Path) -> Result<Option<Environment>, String> {
    Ok(load_saved_credentials(home)?.and_then(|creds| creds.environment()))
}

fn open_owned_home_dir(home: &Path) -> Result<File, String> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let dir = File::from(
        rfs::open(home, flags, Mode::empty())
            .map_err(|_| format!("cannot open home directory {}", home.display()))?,
    );
    let meta = dir
        .metadata()
        .map_err(|_| "cannot inspect home directory")?;
    (meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o022 == 0)
        .then_some(dir)
        .ok_or_else(|| "home directory must be owner-held and not writable by others".into())
}

pub fn load_saved_credentials(home: &Path) -> Result<Option<SavedCredentials>, String> {
    const PRIV_ERR: &str = "native backup credentials must be a private owner file";
    const LIM_ERR: &str = "native backup credential file exceeds its byte limit";
    let Some(raw) = read_private_named(
        &home.join(CLOUD_CREDENTIALS_FILE),
        CONTROL_JSON_MAX_BYTES,
        PRIV_ERR,
        LIM_ERR,
    )?
    else {
        return Ok(None);
    };
    let creds =
        SavedCredentials::parse(&raw).map_err(|_| "invalid native backup credential file")?;
    (!creds.api_key.is_empty())
        .then_some(Some(creds))
        .ok_or_else(|| "native backup credential is empty".into())
}

/// Tags a LastDB Cloud API key can start with. LastDB Cloud mints `ldc_`;
/// keys minted before the switch keep the older `em_` tag and stay valid.
pub const API_KEY_TAGS: [&str; 2] = ["ldc_", "em_"];

/// Split a key or key prefix into its tag and the rest.
#[must_use]
pub fn split_api_key_tag(value: &str) -> Option<(&'static str, &str)> {
    API_KEY_TAGS
        .iter()
        .find_map(|tag| value.strip_prefix(tag).map(|rest| (*tag, rest)))
}

#[must_use]
pub fn is_valid_developer_key(key: &str) -> bool {
    split_api_key_tag(key)
        .is_some_and(|(_, h)| h.len() == 48 && h.bytes().all(|b| b.is_ascii_hexdigit()))
}

#[must_use]
pub fn developer_key_prefix(key: &str) -> Option<String> {
    let (tag, hex_part) = split_api_key_tag(key)?;
    if hex_part.len() < 10 || !hex_part.bytes().take(10).all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let short: String = hex_part.chars().take(10).collect();
    Some(format!("{tag}{short}..."))
}

#[must_use]
pub fn is_valid_key_prefix(prefix: &str) -> bool {
    split_api_key_tag(prefix)
        .and_then(|(_, s)| s.strip_suffix("..."))
        .is_some_and(|h| h.len() == 10 && h.bytes().all(|b| b.is_ascii_hexdigit()))
}

pub fn load_saved_developer_key(home: &Path) -> Result<Option<Zeroizing<String>>, String> {
    const PRIV_ERR: &str = "developer API key file must be a private 0600 owner file";
    const LIM_ERR: &str = "developer API key file exceeds its byte limit";
    let Some(raw) = read_private_named(&home.join(DEVELOPER_API_KEY_FILE), 256, PRIV_ERR, LIM_ERR)?
    else {
        return Ok(None);
    };
    let trimmed = std::str::from_utf8(&raw)
        .map_err(|_| "saved developer API key file is not UTF-8")?
        .trim();
    is_valid_developer_key(trimmed)
        .then(|| Some(Zeroizing::new(trimmed.to_owned())))
        .ok_or_else(|| "saved developer API key file has an invalid key format".into())
}

pub fn save_developer_key(home: &Path, key: &str) -> Result<PathBuf, String> {
    if !is_valid_developer_key(key) {
        return Err("developer API key has an invalid format".into());
    }
    let dir = open_owned_home_dir(home)?;
    match rfs::statat(&dir, DEVELOPER_API_KEY_FILE, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(st) => {
            let reg = rfs::FileType::from_raw_mode(st.st_mode) == rfs::FileType::RegularFile;
            if !reg || st.st_uid != unsafe { libc::geteuid() } || st.st_nlink != 1 {
                return Err("refusing to replace non-regular developer-api-key entry".into());
            }
        }
        Err(rustix::io::Errno::NOENT) => {}
        Err(_) => return Err("cannot inspect existing developer-api-key entry".into()),
    }
    let temp = format!(".developer-api-key.{}.pending", uuid::Uuid::new_v4());
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    #[allow(clippy::unnecessary_cast)]
    let mode = Mode::from_raw_mode(disk_format::layout::PRIVATE_FILE_MODE as rfs::RawMode);
    let mut file = File::from(
        rfs::openat(&dir, temp.as_str(), flags, mode)
            .map_err(|_| "cannot create staged developer-api-key file")?,
    );
    let write_res = (|| -> Result<(), String> {
        rfs::fchmod(&file, mode).map_err(|_| "cannot set 0600 mode on developer-api-key")?;
        let line = Zeroizing::new(format!("{key}\n").into_bytes());
        file.write_all(&line)
            .and_then(|()| file.sync_all())
            .map_err(|_| "cannot write developer-api-key")?;
        rfs::renameat(&dir, temp.as_str(), &dir, DEVELOPER_API_KEY_FILE)
            .map_err(|_| "cannot publish developer-api-key".to_owned())
    })();
    if write_res.is_err() {
        let _ = rfs::unlinkat(&dir, temp.as_str(), AtFlags::empty());
    }
    write_res?;
    dir.sync_all()
        .map_err(|_| "cannot sync home directory after saving developer-api-key".to_owned())?;
    Ok(home.join(DEVELOPER_API_KEY_FILE))
}

pub fn remove_saved_developer_key_if_prefix(home: &Path, prefix: &str) -> Result<bool, String> {
    let Some(saved) = load_saved_developer_key(home)? else {
        return Ok(false);
    };
    if developer_key_prefix(&saved).as_deref() != Some(prefix) {
        return Ok(false);
    }
    let dir = open_owned_home_dir(home)?;
    match rfs::unlinkat(&dir, DEVELOPER_API_KEY_FILE, AtFlags::empty()) {
        Ok(()) => {}
        Err(rustix::io::Errno::NOENT) => return Ok(false),
        Err(_) => return Err("cannot remove revoked developer-api-key file".into()),
    }
    dir.sync_all()
        .map_err(|_| "cannot sync home directory after removing developer-api-key".to_owned())?;
    Ok(true)
}

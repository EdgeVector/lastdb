//! The share link, version 2: the open read link of one database.
//!
//! The link is opaque, not a URL, so the read key does not land in a query string, a browser
//! history or a proxy log. Its text is `lastdb-read-v2.` and the base64url (no padding) of an
//! RFC 8785 JSON object:
//!
//! | member | value |
//! |---|---|
//! | `relay` | the relay that serves the database: `https://…`, or `http://` to a loopback host |
//! | `database` | the database id, 64 lower-case hex digits |
//! | `owner` | the owner's node key, 64 lower-case hex digits |
//! | `owner_locator` | optional; the opaque direct-R2 owner prefix, 64 lower-case hex digits |
//! | `stream` | the owner's stream the reader reads from seq 1, 64 lower-case hex digits |
//! | `key_epoch` | the epoch of `content_key`; the first key of a database is epoch 0 |
//! | `content_key` | the read key of the database, 64 lower-case hex digits, not zero |
//!
//! Presence of `owner_locator` identifies a direct-R2 link; absence keeps a relay share link.
//! The version appears only in the prefix. A reader ignores a member it does not know, and
//! checks that the bytes are the RFC 8785 form of the object it read (unknown members
//! included). A prefix of a newer version is [`TooNew`].

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde_json::{Map, Value};
use zeroize::{Zeroize, Zeroizing};

use crate::TooNew;

/// The text before the version.
pub const STEM: &str = "lastdb-read-v";
/// The version this build writes and reads.
pub const VERSION: u64 = 2;
/// The prefix of a link of this version.
pub const PREFIX: &str = "lastdb-read-v2.";
/// The longest link a reader takes.
pub const MAX_LINK_BYTES: usize = 2048;
/// The longest relay origin.
pub const MAX_RELAY_BYTES: usize = 256;

/// One opened link. `content_key` is cleared when the value leaves memory.
#[derive(Clone, PartialEq, Eq)]
pub struct ShareLink {
    pub relay: String,
    pub database: String,
    pub owner: String,
    /// Opaque direct-R2 owner prefix. `Some` marks a direct-R2 link; `None` is a relay link.
    pub owner_locator: Option<String>,
    pub stream: String,
    pub key_epoch: u64,
    pub content_key: [u8; 32],
}

impl Drop for ShareLink {
    fn drop(&mut self) {
        self.content_key.zeroize();
    }
}

/// A link that cannot be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LinkError {
    #[error("invalid link")]
    Invalid,
    #[error(transparent)]
    TooNew(TooNew),
}

impl ShareLink {
    /// The text of the link.
    ///
    /// # Errors
    ///
    /// A member is not valid, or the link is longer than [`MAX_LINK_BYTES`].
    /// Whether this link names a direct-R2 owner locator.
    #[must_use]
    pub fn is_direct_r2(&self) -> bool {
        self.owner_locator.is_some()
    }

    pub fn encode(&self) -> Result<Zeroizing<String>, LinkError> {
        self.check()?;
        let mut object = Map::new();
        object.insert("relay".into(), Value::String(self.relay.clone()));
        object.insert("database".into(), Value::String(self.database.clone()));
        object.insert("owner".into(), Value::String(self.owner.clone()));
        if let Some(locator) = &self.owner_locator {
            object.insert("owner_locator".into(), Value::String(locator.clone()));
        }
        object.insert("stream".into(), Value::String(self.stream.clone()));
        object.insert("key_epoch".into(), Value::from(self.key_epoch));
        object.insert(
            "content_key".into(),
            Value::String(app_identity_crypto::hex_lower(&self.content_key)),
        );
        let mut value = Value::Object(object);
        let bytes = Zeroizing::new(
            app_identity_crypto::canonicalize(&value).map_err(|_| LinkError::Invalid)?,
        );
        if let Value::Object(object) = &mut value {
            if let Some(Value::String(key)) = object.get_mut("content_key") {
                key.zeroize();
            }
        }
        let text = Zeroizing::new(format!("{PREFIX}{}", URL_SAFE_NO_PAD.encode(&*bytes)));
        if text.len() > MAX_LINK_BYTES {
            return Err(LinkError::Invalid);
        }
        Ok(text)
    }

    /// Open a link.
    ///
    /// # Errors
    ///
    /// [`LinkError::TooNew`] for a newer version, [`LinkError::Invalid`] otherwise.
    pub fn decode(text: &str) -> Result<Self, LinkError> {
        let text = text.trim();
        if text.len() > MAX_LINK_BYTES {
            return Err(LinkError::Invalid);
        }
        let rest = text.strip_prefix(STEM).ok_or(LinkError::Invalid)?;
        let (digits, body) = rest.split_once('.').ok_or(LinkError::Invalid)?;
        if digits.is_empty()
            || digits.len() > 9
            || digits.starts_with('0')
            || !digits.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(LinkError::Invalid);
        }
        let version: u64 = digits.parse().map_err(|_| LinkError::Invalid)?;
        if version > VERSION {
            return Err(LinkError::TooNew(TooNew {
                what: "link",
                version,
            }));
        }
        if version != VERSION
            || body.is_empty()
            || !body
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        {
            return Err(LinkError::Invalid);
        }
        let raw = Zeroizing::new(
            URL_SAFE_NO_PAD
                .decode(body)
                .map_err(|_| LinkError::Invalid)?,
        );
        let mut value: Value = serde_json::from_slice(&raw).map_err(|_| LinkError::Invalid)?;
        let canonical = Zeroizing::new(
            app_identity_crypto::canonicalize(&value).map_err(|_| LinkError::Invalid)?,
        );
        let opened = if *canonical == *raw {
            Self::from_object(&value)
        } else {
            Err(LinkError::Invalid)
        };
        if let Value::Object(object) = &mut value {
            if let Some(Value::String(key)) = object.get_mut("content_key") {
                key.zeroize();
            }
        }
        opened
    }

    fn from_object(value: &Value) -> Result<Self, LinkError> {
        let object = value.as_object().ok_or(LinkError::Invalid)?;
        let text = |name: &str| -> Result<String, LinkError> {
            object
                .get(name)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or(LinkError::Invalid)
        };
        let mut key_hex = Zeroizing::new(text("content_key")?);
        let content_key = hex32(&key_hex).ok_or(LinkError::Invalid)?;
        key_hex.zeroize();
        let owner_locator = match object.get("owner_locator") {
            None => None,
            Some(Value::String(value)) => Some(value.clone()),
            Some(_) => return Err(LinkError::Invalid),
        };
        let link = Self {
            relay: text("relay")?,
            database: text("database")?,
            owner: text("owner")?,
            owner_locator,
            stream: text("stream")?,
            key_epoch: object
                .get("key_epoch")
                .and_then(Value::as_u64)
                .ok_or(LinkError::Invalid)?,
            content_key,
        };
        link.check()?;
        Ok(link)
    }

    fn check(&self) -> Result<(), LinkError> {
        let locator_ok = self
            .owner_locator
            .as_deref()
            .is_none_or(|locator| hex32(locator).is_some());
        let valid = relay_is_valid(&self.relay)
            && hex32(&self.database).is_some()
            && hex32(&self.owner).is_some()
            && locator_ok
            && hex32(&self.stream).is_some()
            && self.content_key != [0; 32];
        if valid {
            Ok(())
        } else {
            Err(LinkError::Invalid)
        }
    }
}

/// Whether `relay` is a relay origin a link may name: `https://<host>[:port][/path]`, or
/// `http://` to `127.0.0.1`, `localhost` or `[::1]`. No user part, query, fragment or space.
#[must_use]
pub fn relay_is_valid(relay: &str) -> bool {
    if relay.is_empty()
        || relay.len() > MAX_RELAY_BYTES
        || !relay
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'?' | b'#' | b'@' | b'\\'))
    {
        return false;
    }
    let (rest, loopback_only) = if let Some(rest) = relay.strip_prefix("https://") {
        (rest, false)
    } else if let Some(rest) = relay.strip_prefix("http://") {
        (rest, true)
    } else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or("");
    let host = if authority.starts_with('[') {
        authority
            .split_once(']')
            .map_or("", |(host, _)| host)
            .trim_start_matches('[')
    } else {
        authority.split(':').next().unwrap_or("")
    };
    if host.is_empty() {
        return false;
    }
    !loopback_only || matches!(host, "127.0.0.1" | "localhost" | "::1")
}

fn hex32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64
        || !text
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    let mut out = [0u8; 32];
    for (index, pair) in text.as_bytes().chunks(2).enumerate() {
        let digits = std::str::from_utf8(pair).ok()?;
        out[index] = u8::from_str_radix(digits, 16).ok()?;
    }
    Some(out)
}

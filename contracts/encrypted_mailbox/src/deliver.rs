//! Bodies and the `#d1` fragment for a deliver link.

use serde::{Deserialize, Serialize};

use crate::signed::require_node_key;
use crate::{
    deliver_address, ContractError, LinkKey, NodeKey, ObjectAddress, Secret, StatementBody,
    MAX_DELIVER_OBJECT_BYTES,
};

/// Fragment version of a deliver link.
pub const DELIVER_LINK_VERSION: &str = "d1";
/// Signing domain for [`DeliverBody`].
pub const DELIVER_DOMAIN: &str = "lastdb-deliver-body-v1";
/// `content_type` of a replaced deliver link. Its data is empty. The wire value is `revoked`.
/// This is not a database grant. A grant ends at its `until_ms`.
pub const REVOKED_CONTENT_TYPE: &str = "revoked";
const MAX_CONTENT_TYPE_LEN: usize = 128;
const MAX_TITLE_CHARS: usize = 120;

/// One published deliver value.
///
/// The body names no expiry. The object stays until the service deletes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliverBody {
    /// Media type, or the exact token [`REVOKED_CONTENT_TYPE`].
    pub content_type: String,
    /// Optional short title. Absent when `content_type` is `revoked`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Payload, base64url without padding. Empty when `content_type` is `revoked`.
    #[serde(with = "bytes_b64")]
    pub data: Vec<u8>,
}

impl StatementBody for DeliverBody {
    const DOMAIN: &'static str = DELIVER_DOMAIN;

    fn check(&self) -> Result<(), ContractError> {
        if !content_type_ok(&self.content_type) || self.data.len() > MAX_DELIVER_OBJECT_BYTES {
            return Err(ContractError::Invalid("deliver"));
        }
        if self.content_type == REVOKED_CONTENT_TYPE {
            return revoked_ok(self);
        }
        if self.data.is_empty() || !title_ok(self.title.as_deref()) {
            return Err(ContractError::Invalid("deliver"));
        }
        bounded_canonical(self)
    }
}

impl DeliverBody {
    /// Whether this object tells old-link readers to stop.
    #[must_use]
    pub fn is_revoked(&self) -> bool {
        self.content_type == REVOKED_CONTENT_TYPE
    }
}

/// `d1.<publisher hex>.<secret hex>.<link key hex>`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliverLink {
    /// Publisher node key named by the link and required on the signature.
    pub publisher: NodeKey,
    /// Secret mixed into the fixed deliver address.
    pub secret: Secret,
    /// AES-256-GCM key for the object.
    pub link_key: LinkKey,
}

impl std::fmt::Debug for DeliverLink {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeliverLink")
            .field("publisher", &self.publisher)
            .field("secret", &self.secret)
            .field("link_key", &self.link_key)
            .finish()
    }
}

impl DeliverLink {
    /// Fragment after `#`, without a viewer origin.
    #[must_use]
    pub fn fragment(&self) -> String {
        format!(
            "{DELIVER_LINK_VERSION}.{}.{}.{}",
            self.publisher.to_hex(),
            self.secret.to_hex(),
            self.link_key.to_hex()
        )
    }

    /// Parse a fragment or a URL whose fragment is a deliver link.
    pub fn parse(text: &str) -> Result<Self, ContractError> {
        let fragment = text.rsplit_once('#').map_or(text, |(_, fragment)| fragment);
        parse_fragment(fragment)
    }

    /// Fixed deliver address for this link. It does not change with the day.
    pub fn address(&self) -> Result<ObjectAddress, ContractError> {
        self.secret.check()?;
        self.link_key.check()?;
        require_node_key(self.publisher)?;
        Ok(deliver_address(&self.publisher, self.secret.as_bytes()))
    }
}

/// Parse the deliver link fragment `d1.<publisher>.<secret>.<link_key>`.
pub fn parse_deliver_link(text: &str) -> Result<DeliverLink, ContractError> {
    DeliverLink::parse(text)
}

fn parse_fragment(fragment: &str) -> Result<DeliverLink, ContractError> {
    let mut parts = fragment.split('.');
    let version = parts.next();
    let publisher = parts.next();
    let secret = parts.next();
    let link_key = parts.next();
    if version != Some(DELIVER_LINK_VERSION) || parts.next().is_some() {
        return Err(ContractError::Invalid("deliver_link"));
    }
    let publisher = publisher.ok_or(ContractError::Invalid("deliver_link"))?;
    let secret = secret.ok_or(ContractError::Invalid("deliver_link"))?;
    let link_key = link_key.ok_or(ContractError::Invalid("deliver_link"))?;
    let link = DeliverLink {
        publisher: NodeKey::from_hex(publisher)
            .map_err(|_| ContractError::Invalid("deliver_link"))?,
        secret: Secret::from_hex(secret)?,
        link_key: LinkKey::from_hex(link_key)?,
    };
    require_node_key(link.publisher)?;
    Ok(link)
}

fn revoked_ok(body: &DeliverBody) -> Result<(), ContractError> {
    if body.data.is_empty() && body.title.is_none() {
        Ok(())
    } else {
        Err(ContractError::Invalid("deliver.revoked"))
    }
}

fn bounded_canonical(body: &DeliverBody) -> Result<(), ContractError> {
    let value = serde_json::to_value(body).map_err(|_| ContractError::Encoding)?;
    let bytes = app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
    if bytes.len() > MAX_DELIVER_OBJECT_BYTES {
        Err(ContractError::Invalid("deliver.bytes"))
    } else {
        Ok(())
    }
}

fn content_type_ok(value: &str) -> bool {
    let bytes = value.as_bytes();
    (1..=MAX_CONTENT_TYPE_LEN).contains(&bytes.len()) && bytes.iter().all(u8::is_ascii_graphic)
}

fn title_ok(title: Option<&str>) -> bool {
    title.is_none_or(|title| {
        let count = title.chars().count();
        (1..=MAX_TITLE_CHARS).contains(&count) && !title.chars().any(char::is_control)
    })
}

mod bytes_b64 {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(deserializer)?;
        let bytes = URL_SAFE_NO_PAD
            .decode(text.as_bytes())
            .map_err(serde::de::Error::custom)?;
        if URL_SAFE_NO_PAD.encode(&bytes) != text {
            return Err(serde::de::Error::custom("non-canonical base64url"));
        }
        Ok(bytes)
    }
}

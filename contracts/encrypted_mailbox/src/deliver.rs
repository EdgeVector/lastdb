//! Bodies and the `#d1` fragment for a deliver link.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};

use crate::signed::require_node_key;
use crate::{
    deliver_address, ContractError, LinkKey, NodeKey, ObjectAddress, ObjectBody, ObjectKind,
    Secret, StatementBody, MAX_DELIVER_OBJECT_BYTES,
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
const DELIVER_PREFIX: &str = "{\"content_type\":";
const DELIVER_MID_DATA: &str = ",\"data\":\"";
const DELIVER_MID_TITLE: &str = "\",\"title\":";
const DELIVER_END_NO_TITLE: &str = "\"}";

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
        if !content_type_ok(&self.content_type) {
            return Err(ContractError::Invalid("deliver"));
        }
        if self.content_type == REVOKED_CONTENT_TYPE {
            return revoked_ok(self);
        }
        if self.data.is_empty() || !title_ok(self.title.as_deref()) {
            return Err(ContractError::Invalid("deliver"));
        }
        let (_, _, total) = canonical_deliver_parts(self)?;
        if total > MAX_DELIVER_OBJECT_BYTES {
            return Err(ContractError::Invalid("deliver.bytes"));
        }
        Ok(())
    }

    fn canonical_json(&self) -> Result<Vec<u8>, ContractError> {
        let (ct_json, title_json, total) = canonical_deliver_parts(self)?;
        if total > MAX_DELIVER_OBJECT_BYTES {
            return Err(ContractError::Invalid("deliver.bytes"));
        }
        let mut out = String::with_capacity(total);
        out.push_str(DELIVER_PREFIX);
        out.push_str(&ct_json);
        out.push_str(DELIVER_MID_DATA);
        URL_SAFE_NO_PAD.encode_string(&self.data, &mut out);
        if let Some(title) = title_json {
            out.push_str(DELIVER_MID_TITLE);
            out.push_str(&title);
            out.push('}');
        } else {
            out.push_str(DELIVER_END_NO_TITLE);
        }
        Ok(out.into_bytes())
    }
}

impl ObjectBody for DeliverBody {
    const KIND: ObjectKind = ObjectKind::DeliverObject;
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
        let secret = self.secret.to_hex();
        let link_key = self.link_key.to_hex();
        format!(
            "{DELIVER_LINK_VERSION}.{}.{}.{}",
            self.publisher.to_hex(),
            secret.as_str(),
            link_key.as_str()
        )
    }

    /// Parse a fragment or a URL whose fragment is a deliver link.
    pub fn parse(text: &str) -> Result<Self, ContractError> {
        let fragment = text.split_once('#').map_or(text, |(_, fragment)| fragment);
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

fn canonical_deliver_parts(
    body: &DeliverBody,
) -> Result<(String, Option<String>, usize), ContractError> {
    let ct_json = canonical_string_json(&body.content_type)?;
    let title_json = body
        .title
        .as_deref()
        .map(canonical_string_json)
        .transpose()?;
    let b64_len = base64url_len(body.data.len())?;
    let suffix_len = if let Some(title) = title_json.as_deref() {
        DELIVER_MID_TITLE
            .len()
            .checked_add(title.len())
            .and_then(|n| n.checked_add(1))
            .ok_or(ContractError::Invalid("deliver.bytes"))?
    } else {
        DELIVER_END_NO_TITLE.len()
    };
    let total = DELIVER_PREFIX
        .len()
        .checked_add(ct_json.len())
        .and_then(|n| n.checked_add(DELIVER_MID_DATA.len()))
        .and_then(|n| n.checked_add(b64_len))
        .and_then(|n| n.checked_add(suffix_len))
        .ok_or(ContractError::Invalid("deliver.bytes"))?;
    Ok((ct_json, title_json, total))
}

fn canonical_string_json(text: &str) -> Result<String, ContractError> {
    let value = serde_json::Value::String(text.to_owned());
    let bytes = app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
    String::from_utf8(bytes).map_err(|_| ContractError::Encoding)
}

fn base64url_len(raw_len: usize) -> Result<usize, ContractError> {
    let rem = match raw_len % 3 {
        0 => 0,
        1 => 2,
        _ => 3,
    };
    (raw_len / 3)
        .checked_mul(4)
        .and_then(|n| n.checked_add(rem))
        .ok_or(ContractError::Invalid("deliver.bytes"))
}

fn content_type_ok(value: &str) -> bool {
    let bytes = value.as_bytes();
    if !(1..=MAX_CONTENT_TYPE_LEN).contains(&bytes.len()) || value.trim() != value {
        return false;
    }
    if value == REVOKED_CONTENT_TYPE {
        return true;
    }
    let (essence, params) = value
        .split_once(';')
        .map_or((value, None), |(essence, params)| {
            (essence.trim_end_matches(' '), Some(params))
        });
    let Some((media_type, subtype)) = essence.split_once('/') else {
        return false;
    };
    if !mime_token_ok(media_type) || !mime_token_ok(subtype) {
        return false;
    }
    params.is_none_or(|rest| {
        !rest.trim().is_empty()
            && rest
                .bytes()
                .all(|byte| byte.is_ascii_graphic() || byte == b' ')
    })
}

fn mime_token_ok(token: &str) -> bool {
    !token.is_empty()
        && token.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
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

    use crate::MAX_DELIVER_OBJECT_BYTES;

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        let text = String::deserialize(deserializer)?;
        if text.len() > MAX_DELIVER_OBJECT_BYTES {
            return Err(serde::de::Error::custom(
                "deliver data exceeds maximum size",
            ));
        }
        URL_SAFE_NO_PAD
            .decode(text.as_bytes())
            .map_err(serde::de::Error::custom)
    }
}

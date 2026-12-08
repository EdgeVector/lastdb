//! Typed request, reply, and canonical base64 helpers for `POST /v1/x/mailbox`.

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::client::{json, Client};
use crate::error::{Error, Result};

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Cloud environment selector (`"dev"` or `"prod"`) for hosted mailbox actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MailboxEnvironment {
    Dev,
    Prod,
}

/// Encrypted mailbox object kind (`"mailbox"` or `"deliver"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MailboxKind {
    Mailbox,
    Deliver,
}

/// Clear object header authenticated as associated data by `seal` and returned by `open`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MailboxHeader {
    pub version: u16,
    pub kind: MailboxKind,
    pub address: String,
    pub issued_at_ms: String,
}

impl MailboxHeader {
    /// Construct a version-1 `"mailbox"` object header for `address` and decimal `issued_at_ms`.
    #[must_use]
    pub fn new(address: &str, issued_at_ms: &str) -> Self {
        Self {
            version: 1,
            kind: MailboxKind::Mailbox,
            address: address.to_owned(),
            issued_at_ms: issued_at_ms.to_owned(),
        }
    }
}

/// Tagged `POST /v1/x/mailbox` request union (8 actions).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum MailboxRequest {
    Identity,
    Sign {
        purpose: String,
        payload: Value,
    },
    Verify {
        purpose: String,
        statement: String,
    },
    Seal {
        header: MailboxHeader,
        recipient_key: String,
        plaintext: String,
    },
    Open {
        object: String,
    },
    RegisterVoucher {
        voucher_hash: String,
        address: String,
        ends_at_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        environment: Option<MailboxEnvironment>,
    },
    Upload {
        object: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        voucher: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        environment: Option<MailboxEnvironment>,
    },
    Fetch {
        kind: MailboxKind,
        address: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        environment: Option<MailboxEnvironment>,
    },
}

/// Successful `POST /v1/x/mailbox` reply (`ok == true` plus action-specific fields).
///
/// `Debug` prints `ok` and field names only so decrypted plaintext is never formatted.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct MailboxReply {
    pub ok: bool,
    #[serde(default, flatten)]
    pub fields: Map<String, Value>,
}

impl fmt::Debug for MailboxReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys: Vec<&str> = self.fields.keys().map(String::as_str).collect();
        f.debug_struct("MailboxReply")
            .field("ok", &self.ok)
            .field("field_keys", &keys)
            .finish()
    }
}

impl MailboxReply {
    /// Look up an action-specific field by name.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.fields.get(key)
    }

    /// Look up a string action-specific field by name.
    #[must_use]
    pub fn get_str(&self, key: &str) -> Option<&str> {
        self.fields.get(key).and_then(Value::as_str)
    }

    /// Look up an unsigned integer action-specific field by name.
    #[must_use]
    pub fn get_u64(&self, key: &str) -> Option<u64> {
        self.fields.get(key).and_then(Value::as_u64)
    }

    /// Parse the `"header"` object returned by `action = "open"`.
    ///
    /// # Errors
    /// [`Error::Unexpected`] when `"header"` is absent or malformed.
    pub fn header(&self) -> Result<MailboxHeader> {
        let value = self
            .fields
            .get("header")
            .cloned()
            .ok_or_else(|| Error::Unexpected("mailbox reply has no header".into()))?;
        serde_json::from_value(value)
            .map_err(|error| Error::Unexpected(format!("invalid mailbox reply header: {error}")))
    }
}

impl Client {
    /// `POST /v1/x/mailbox` with a raw JSON object. Requires the calling app's `mailbox` extension.
    ///
    /// Validates that the returned JSON is an object with `ok == true`.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or [`Error::Unexpected`] if `ok` is not `true`.
    pub fn mailbox(&self, request: &Value) -> Result<Value> {
        let body = json(&self.app_call("/v1/x/mailbox", request, &[])?)?;
        let is_ok = body
            .as_object()
            .and_then(|map| map.get("ok"))
            .and_then(Value::as_bool)
            == Some(true);
        if !is_ok {
            return Err(Error::Unexpected(format!("invalid mailbox reply: {body}")));
        }
        Ok(body)
    }

    /// Typed `POST /v1/x/mailbox`: send a [`MailboxRequest`] and parse a [`MailboxReply`].
    ///
    /// # Errors
    /// A serialization error, transport failure, the node's refusal, or [`Error::Unexpected`].
    pub fn mailbox_typed(&self, request: &MailboxRequest) -> Result<MailboxReply> {
        let payload = serde_json::to_value(request)
            .map_err(|error| Error::Request(format!("the mailbox request: {error}")))?;
        let body = self.mailbox(&payload)?;
        serde_json::from_value(body)
            .map_err(|error| Error::Unexpected(format!("the mailbox reply: {error}")))
    }
}

/// Encode `bytes` as canonical standard-padded RFC 4648 base64 accepted by `/v1/x/mailbox`.
#[must_use]
pub fn encode_base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        match chunk {
            [b0, b1, b2] => {
                let n = (u32::from(*b0) << 16) | (u32::from(*b1) << 8) | u32::from(*b2);
                out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize] as char);
                out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize] as char);
                out.push(B64_ALPHABET[((n >> 6) & 0x3f) as usize] as char);
                out.push(B64_ALPHABET[(n & 0x3f) as usize] as char);
            }
            [b0, b1] => {
                let n = (u32::from(*b0) << 16) | (u32::from(*b1) << 8);
                out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize] as char);
                out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize] as char);
                out.push(B64_ALPHABET[((n >> 6) & 0x3f) as usize] as char);
                out.push('=');
            }
            [b0] => {
                let n = u32::from(*b0) << 16;
                out.push(B64_ALPHABET[((n >> 18) & 0x3f) as usize] as char);
                out.push(B64_ALPHABET[((n >> 12) & 0x3f) as usize] as char);
                out.push('=');
                out.push('=');
            }
            _ => {}
        }
    }
    out
}

fn decode_sextet(byte: u8) -> Option<u8> {
    match byte {
        b'A'..=b'Z' => Some(byte - b'A'),
        b'a'..=b'z' => Some(byte - b'a' + 26),
        b'0'..=b'9' => Some(byte - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

/// Decode canonical standard-padded RFC 4648 base64, rejecting non-canonical padding or trailing bits.
///
/// # Errors
/// [`Error::Request`] when `input` is not canonical standard-padded base64.
pub fn decode_base64(input: &str) -> Result<Vec<u8>> {
    if input.is_empty() {
        return Ok(Vec::new());
    }
    if !input.len().is_multiple_of(4) {
        return Err(Error::Request(
            "base64 length must be a multiple of 4".into(),
        ));
    }
    let groups = input.as_bytes().chunks_exact(4);
    let total_groups = groups.len();
    let mut out = Vec::with_capacity(total_groups * 3);
    for (index, quad) in groups.enumerate() {
        let is_last = index + 1 == total_groups;
        let s0 = decode_sextet(quad[0])
            .ok_or_else(|| Error::Request("invalid base64 character".into()))?;
        let s1 = decode_sextet(quad[1])
            .ok_or_else(|| Error::Request("invalid base64 character".into()))?;
        if quad[2] == b'=' {
            if !is_last || quad[3] != b'=' || (s1 & 0x0f) != 0 {
                return Err(Error::Request("noncanonical base64 padding".into()));
            }
            out.push((s0 << 2) | (s1 >> 4));
        } else if quad[3] == b'=' {
            let s2 = decode_sextet(quad[2])
                .ok_or_else(|| Error::Request("invalid base64 character".into()))?;
            if !is_last || (s2 & 0x03) != 0 {
                return Err(Error::Request("noncanonical base64 padding".into()));
            }
            out.push((s0 << 2) | (s1 >> 4));
            out.push((s1 << 4) | (s2 >> 2));
        } else {
            let s2 = decode_sextet(quad[2])
                .ok_or_else(|| Error::Request("invalid base64 character".into()))?;
            let s3 = decode_sextet(quad[3])
                .ok_or_else(|| Error::Request("invalid base64 character".into()))?;
            out.push((s0 << 2) | (s1 >> 4));
            out.push((s1 << 4) | (s2 >> 2));
            out.push((s2 << 6) | s3);
        }
    }
    Ok(out)
}

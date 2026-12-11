//! `POST /v1/x/mailbox` ([`MailboxRoute`]) on [`Client`], and canonical base64 helpers.
//!
//! Each action is a contract request struct, and the reply is the reply type the contract gives
//! that action ([`lastdb_api::ActionRequest::Reply`]). Request and reply types that can carry
//! plaintext or a secret do not implement `Debug`.

use lastdb_api::route::MailboxRoute;
use lastdb_api::{
    ActionRequest, MailboxFetchRequest, MailboxIdentityRequest, MailboxOpenRequest,
    MailboxRegisterVoucherRequest, MailboxSealRequest, MailboxSignRequest, MailboxUploadRequest,
    MailboxVerifyRequest,
};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::client::Client;
use crate::error::{Error, Result};

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// One action of the `/v1/x/mailbox` request union. Only the contract's mailbox action structs
/// implement it, so a databases action cannot be sent here.
pub trait MailboxAction: ActionRequest + Serialize {}

macro_rules! mailbox_actions {
    ($($request:ty),+ $(,)?) => {
        $( impl MailboxAction for $request {} )+
    };
}

mailbox_actions!(
    MailboxIdentityRequest,
    MailboxSignRequest,
    MailboxVerifyRequest,
    MailboxSealRequest,
    MailboxOpenRequest,
    MailboxRegisterVoucherRequest,
    MailboxUploadRequest,
    MailboxFetchRequest,
);

impl Client {
    /// Send one mailbox action and parse the reply type of that action. Requires the calling
    /// app's `mailbox` extension.
    ///
    /// # Errors
    /// A transport failure, the node's refusal, or a reply that is not the action's reply type.
    pub fn mailbox<A>(&self, request: &A) -> Result<A::Reply>
    where
        A: MailboxAction,
        A::Reply: DeserializeOwned,
    {
        self.call_action::<MailboxRoute, A>(request, &[])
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

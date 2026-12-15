//! Decode LastDB Cloud JSON replies by the typed route and HTTP status.
//!
//! Only a response declared by the route may be decoded. A declared JSON success is the
//! route's reply type. A declared JSON refusal is [`CloudApiError`], whose closed `code` the
//! caller matches. Never probe a success body as the error type or read meaning from an
//! undeclared response.

use crate::error::{CloudApiError, CloudErrorCode};
use crate::route::{ResponseBody, Route};

/// Why a cloud JSON reply does not match the route's declared response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CloudReplyError {
    /// A declared JSON body does not match its response type.
    Shape,
    /// A declared error status with the contract's refusal body.
    Refused {
        /// HTTP status of the answer.
        status: u16,
        /// The refusal.
        error: Box<CloudApiError>,
    },
    /// The status is undeclared, or its body is not a declared JSON refusal. Only the status
    /// is known.
    Undeclared {
        /// HTTP status of the answer.
        status: u16,
    },
}

impl CloudReplyError {
    /// The refusal code, when the answer is a declared refusal.
    #[must_use]
    pub fn code(&self) -> Option<CloudErrorCode> {
        self.refusal().map(|error| error.code)
    }

    /// The declared refusal, when the answer is one.
    #[must_use]
    pub fn refusal(&self) -> Option<&CloudApiError> {
        match self {
            Self::Refused { error, .. } => Some(error),
            Self::Shape | Self::Undeclared { .. } => None,
        }
    }
}

/// Decode a declared JSON refusal body, or return its status without reading another shape.
#[must_use]
fn decode_refusal(status: u16, bytes: &[u8]) -> CloudReplyError {
    match serde_json::from_slice::<CloudApiError>(bytes) {
        Ok(error) => CloudReplyError::Refused {
            status,
            error: Box::new(error),
        },
        Err(_) => CloudReplyError::Undeclared { status },
    }
}

/// Decode one response declared by route marker `R`.
///
/// A status not listed on the route is undeclared. A JSON success is decoded only as
/// `R::Reply`; a JSON refusal is decoded only as [`CloudApiError`]. Empty and binary replies
/// cannot be consumed by this JSON decoder.
pub fn decode_json_reply<R: Route>(status: u16, bytes: &[u8]) -> Result<R::Reply, CloudReplyError>
where
    R::Reply: serde::de::DeserializeOwned,
{
    let Some(response) = R::INFO
        .responses
        .iter()
        .find(|response| response.status.parse::<u16>().ok() == Some(status))
    else {
        return Err(CloudReplyError::Undeclared { status });
    };
    match response.body {
        ResponseBody::Json(schema) if (200..300).contains(&status) && schema == R::INFO.reply => {
            serde_json::from_slice(bytes).map_err(|_| CloudReplyError::Shape)
        }
        ResponseBody::Error if !(200..300).contains(&status) => Err(decode_refusal(status, bytes)),
        ResponseBody::Json(_)
        | ResponseBody::Error
        | ResponseBody::Binary
        | ResponseBody::Empty => Err(CloudReplyError::Undeclared { status }),
    }
}

/// One member of a signed list or a reply list, read on its own.
///
/// A member this build cannot read is [`Readable::Unreadable`], so a reader skips it and keeps
/// the rest of the list. Only a member of a list may be read this way; the list itself and its
/// required members are read whole.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Readable<T> {
    /// The member, read.
    Read(T),
    /// A member this build cannot read.
    Unreadable,
}

impl<T> Readable<T> {
    /// The member, or `None` when it could not be read.
    pub fn into_read(self) -> Option<T> {
        match self {
            Readable::Read(member) => Some(member),
            Readable::Unreadable => None,
        }
    }
}

impl<'de, T: serde::de::DeserializeOwned> serde::Deserialize<'de> for Readable<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let member = serde_json::Value::deserialize(deserializer)?;
        Ok(serde_json::from_value(member).map_or(Readable::Unreadable, Readable::Read))
    }
}

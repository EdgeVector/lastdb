//! Versioned frames on one bound authenticated encrypted peer connection.

use serde::{Deserialize, Serialize};

use crate::{peer, ContractError, Hex32, Lane, Scope, MAX_CONTROL_BYTES, PROTOCOL, REVISION, U64};

/// The closed peer message vocabulary for protocol 1.1.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    content = "body",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum PeerMessage {
    /// One already committed immutable file.
    HaveLog(peer::HaveLog),
    /// One lane-homogeneous page of published progress.
    Heads(peer::HeadsPage),
    /// Request a bounded range of a committed file.
    WantFile(peer::WantFile),
    /// Exact bytes of a committed file.
    File(peer::FileChunk),
    /// A cache miss; never a proof of no history.
    Gap(peer::Gap),
}

impl PeerMessage {
    /// Protected namespace, checked independently on every frame.
    #[must_use]
    pub const fn scope(&self) -> Scope {
        match self {
            Self::HaveLog(body) => body.scope,
            Self::Heads(body) => body.scope,
            Self::WantFile(body) => body.scope,
            Self::File(body) => body.scope,
            Self::Gap(body) => body.scope,
        }
    }

    /// The read-access boundary the sender must authorize before enqueue and send.
    #[must_use]
    pub const fn lane(&self) -> Lane {
        match self {
            Self::HaveLog(body) => body.file.stream.lane,
            Self::Heads(body) => body.lane,
            Self::WantFile(body) => body.file.stream.lane,
            Self::File(body) => body.file.stream.lane,
            Self::Gap(body) => body.file.stream.lane,
        }
    }

    fn check(&self) -> Result<(), ContractError> {
        match self {
            Self::HaveLog(body) => body.check(),
            Self::Heads(body) => body.check(),
            Self::WantFile(body) => body.check(),
            Self::File(body) => body.decode().map(|_| ()),
            Self::Gap(body) => body.check(),
        }
    }
}

/// JSON frame; its channel authentication is established by the signed peer-binding transcript.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerFrame {
    /// Exact negotiated major.
    pub protocol: u16,
    /// Exact negotiated revision.
    pub revision: u16,
    /// Session derived from both endpoints' challenges and observed transport identities.
    pub session_id: Hex32,
    /// Per-direction consecutive sequence, starting at one on a fresh session.
    pub frame_seq: U64,
    /// Typed database-scoped payload, not an arbitrary extension map.
    pub message: PeerMessage,
}

impl PeerFrame {
    /// Validate context and replay order. The caller advances the counter only after acceptance.
    /// This does not replace current recipient authorization or committed-file verification.
    pub fn check(
        &self,
        scope: Scope,
        session_id: Hex32,
        previous_frame_seq: U64,
    ) -> Result<(), ContractError> {
        if self.protocol != PROTOCOL || self.revision != REVISION {
            return Err(ContractError::Version);
        }
        self.message.check()?;
        if session_id == Hex32::ZERO
            || self.session_id != session_id
            || self.message.scope() != scope
            || previous_frame_seq.get().checked_add(1) != Some(self.frame_seq.get())
        {
            return Err(ContractError::Invalid("peer.frame.binding_or_order"));
        }
        Ok(())
    }
}

/// Bound raw untrusted JSON before decoding any nested frame, proof or control request.
pub fn decode_bounded<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ContractError> {
    if bytes.is_empty() || bytes.len() > MAX_CONTROL_BYTES {
        return Err(ContractError::Invalid("message.bytes"));
    }
    serde_json::from_slice(bytes).map_err(|_| ContractError::Invalid("message.encoding"))
}

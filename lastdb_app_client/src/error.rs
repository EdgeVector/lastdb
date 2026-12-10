//! Typed errors. A caller matches on the variant and the `code`, never on message text.

use std::fmt;

use crate::contract::{
    ERR_BIRTH_PENDING, ERR_BUSY, ERR_FIRST_SNAPSHOT_PENDING, ERR_KEY_FILLING, ERR_SCHEMA_ABSENT,
    ERR_UPGRADING,
};

/// The result of a call of this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// `Error.properties.code` of a read through an alternate key that the node is still filling,
/// after its own wait. Read again: the same read answers when the fill ends.
pub const KEY_FILLING_CODE: &str = ERR_KEY_FILLING;

/// `Error.properties.code` of a request that names a schema no schema on this node has. The
/// schema is not installed or not loaded here. Declare or install it; a retry does not help.
pub const SCHEMA_ABSENT_CODE: &str = ERR_SCHEMA_ABSENT;

/// The codes of a refusal made before the node changed anything, for a node that is loaded
/// (`busy`), holding writes during an upgrade (`upgrading`), still waiting for a
/// database's birth (`birth_pending`), or still waiting to publish its first snapshot
/// (`first_snapshot_pending`). HTTP 503 with no code is `busy`. The same call, sent again
/// after `Retry-After`, can succeed. See [`crate::retry_busy`].
pub const BUSY_CODES: [&str; 4] = [
    ERR_BUSY,
    ERR_UPGRADING,
    ERR_BIRTH_PENDING,
    ERR_FIRST_SNAPSHOT_PENDING,
];

/// A refusal of the node, from `{ "error": { "code", "message", "index", "reason" } }`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    /// The HTTP status. 200 for a failed item of a read list.
    pub status: u16,
    /// The stable code (`invalid_request`, `conflict`, `busy`, `key_filling`, ...). Empty when the
    /// node sent none.
    pub code: String,
    /// For people. It can change.
    pub message: String,
    /// The zero-based position of the mutation a write refusal concerns.
    pub index: Option<usize>,
    /// Why a write condition failed: `exists`, `absent` or `revision`.
    pub reason: Option<String>,
    /// Seconds from the `Retry-After` header, when the node sent one.
    pub retry_after: Option<u64>,
}

impl ApiError {
    /// No schema of that exact name is on this node. Declare or install it first.
    #[must_use]
    pub fn is_schema_absent(&self) -> bool {
        self.code == SCHEMA_ABSENT_CODE
    }

    /// The node refused because it is loaded or not ready yet: HTTP 503, or a code of
    /// [`BUSY_CODES`]. This also holds for one failed item of a read list (status 200).
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.status == 503 || BUSY_CODES.contains(&self.code.as_str())
    }

    /// The read went through a key that is still being filled. Read again.
    #[must_use]
    pub fn is_key_filling(&self) -> bool {
        self.code == KEY_FILLING_CODE
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LastDB {} {}: {}", self.status, self.code, self.message)?;
        match (&self.reason, self.index) {
            (Some(reason), Some(index)) => write!(f, " (reason {reason}, mutation {index})"),
            (Some(reason), None) => write!(f, " (reason {reason})"),
            _ => Ok(()),
        }
    }
}

/// Everything that can go wrong in a call.
#[derive(Debug)]
pub enum Error {
    /// No socket path could be found, or the path does not exist.
    NoSocket(String),
    /// The connection failed, timed out, or broke.
    Transport(String),
    /// The call was refused before it was sent (an empty list, more than 64 reads, a bad header).
    Request(String),
    /// The node refused the request.
    Api(ApiError),
    /// A write condition did not hold: HTTP 409 `conflict`. `reason` says why and `index` which
    /// mutation. Read the record again and decide.
    Conflict(ApiError),
    /// The node reports an `api_version` below the one the caller requires.
    NodeTooOld {
        required: u32,
        reported: u32,
        build: Option<String>,
    },
    /// The node answered in a shape this client does not model.
    Unexpected(String),
}

impl Error {
    /// The node's refusal, for the two variants that carry one.
    #[must_use]
    pub fn api(&self) -> Option<&ApiError> {
        match self {
            Self::Api(error) | Self::Conflict(error) => Some(error),
            _ => None,
        }
    }

    /// The refusal for a key that is still being filled. See [`crate::retry_key_filling`].
    #[must_use]
    pub fn is_key_filling(&self) -> bool {
        self.api().is_some_and(ApiError::is_key_filling)
    }

    /// A write condition did not hold.
    #[must_use]
    pub fn is_conflict(&self) -> bool {
        matches!(self, Self::Conflict(_))
    }

    /// The node is busy or not ready: HTTP 503, or a code of [`BUSY_CODES`] (`busy`, `upgrading`,
    /// `birth_pending`, `first_snapshot_pending`). The node refused before it changed anything.
    /// See [`crate::retry_busy`].
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.api().is_some_and(ApiError::is_busy)
    }

    /// The request names a schema that is not on this node (code `schema_absent`).
    #[must_use]
    pub fn is_schema_absent(&self) -> bool {
        self.api().is_some_and(ApiError::is_schema_absent)
    }
}

impl From<ApiError> for Error {
    fn from(error: ApiError) -> Self {
        if error.status == 409 && error.code == "conflict" {
            Self::Conflict(error)
        } else {
            Self::Api(error)
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSocket(message) => write!(f, "no LastDB socket: {message}"),
            Self::Transport(message) => write!(f, "LastDB transport: {message}"),
            Self::Request(message) => write!(f, "LastDB request refused by the client: {message}"),
            Self::Api(error) | Self::Conflict(error) => write!(f, "{error}"),
            Self::NodeTooOld {
                required,
                reported,
                build,
            } => write!(
                f,
                "the node reports api_version {reported}, below the {required} this client needs (build {})",
                build.as_deref().unwrap_or("unknown")
            ),
            Self::Unexpected(message) => write!(f, "unexpected LastDB reply: {message}"),
        }
    }
}

impl std::error::Error for Error {}

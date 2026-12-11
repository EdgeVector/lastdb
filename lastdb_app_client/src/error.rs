//! Typed errors. A caller matches on the variant and the [`ErrorCode`], never on message text.

use std::fmt;

use lastdb_api::ErrorCode;

/// The result of a call of this crate.
pub type Result<T> = std::result::Result<T, Error>;

/// The codes of a refusal made before the node changed anything, for a node that is loaded
/// (`busy`), holding writes during an upgrade (`upgrading`), or still waiting for a
/// database's birth (`birth_pending`). The same call, sent again after `Retry-After`, can
/// succeed. See [`crate::retry_busy`].
pub const BUSY_CODES: [ErrorCode; 3] = [
    ErrorCode::Busy,
    ErrorCode::Upgrading,
    ErrorCode::BirthPending,
];

/// A refusal of the node: the contract [`lastdb_api::Error`] of an `ErrorEnvelope`, with the
/// HTTP status and the `Retry-After` header it came with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    /// The HTTP status. 200 for a failed item of a read list.
    pub status: u16,
    /// The refusal as the node sent it.
    pub error: lastdb_api::Error,
    /// Seconds from the `Retry-After` header, when the node sent one.
    pub retry_after: Option<u64>,
}

impl ApiError {
    /// The refusal code.
    #[must_use]
    pub fn code(&self) -> ErrorCode {
        self.error.code
    }

    /// No schema of that exact name is on this node. Declare or install it first.
    #[must_use]
    pub fn is_schema_absent(&self) -> bool {
        self.error.code == ErrorCode::SchemaAbsent
    }

    /// The node refused because it is loaded or not ready yet: HTTP 503, or a code of
    /// [`BUSY_CODES`]. This also holds for one failed item of a read list (status 200).
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.status == 503 || BUSY_CODES.contains(&self.error.code)
    }

    /// The read went through a key that is still being filled. Read again.
    #[must_use]
    pub fn is_key_filling(&self) -> bool {
        self.error.code == ErrorCode::KeyFilling
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let error = &self.error;
        write!(
            f,
            "LastDB {} {}: {}",
            self.status,
            error.code.as_str(),
            error.message
        )?;
        match (error.reason, error.index) {
            (Some(reason), Some(index)) => {
                write!(f, " (reason {}, mutation {index})", reason.as_str())
            }
            (Some(reason), None) => write!(f, " (reason {})", reason.as_str()),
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
    /// The node speaks another `api_version` than this client. There is one version and no
    /// supported range.
    VersionMismatch {
        client: u32,
        node: u32,
        build: String,
    },
    /// The node answered with a body that is not the contract type of the route.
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

    /// The node is busy or not ready: HTTP 503, or a code of [`BUSY_CODES`]. The node refused
    /// before it changed anything. See [`crate::retry_busy`].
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
        if error.status == 409 && error.error.code == ErrorCode::Conflict {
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
            Self::VersionMismatch {
                client,
                node,
                build,
            } => write!(
                f,
                "the node (build {build}) speaks api_version {node}; this client speaks {client}"
            ),
            Self::Unexpected(message) => write!(f, "unexpected LastDB reply: {message}"),
        }
    }
}

impl std::error::Error for Error {}

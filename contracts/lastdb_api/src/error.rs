//! The one error envelope of every route, its closed error codes, and typed error detail.
//!
//! Every refusal on the app socket and on the owner socket, at every status (404 and 405
//! included), is one [`ErrorEnvelope`]. There is no plain-text error and no other error shape.

use serde::{Deserialize, Serialize};

/// The HTTP statuses the app API answers with. Every other status maps onto one of them.
#[must_use]
pub const fn normalize_status(status: u16) -> u16 {
    match status {
        400 | 422 => 400,
        401 | 403 => 403,
        404 => 404,
        405 => 405,
        409 => 409,
        413 => 413,
        423 | 429 | 503 => 503,
        507 => 507,
        _ => 500,
    }
}

macro_rules! error_codes {
    ($( $variant:ident = $wire:literal ),+ $(,)?) => {
        /// Machine-readable refusal code of `Error.code`. The list is closed: a node sends no
        /// other code, and a client refuses a reply with another code.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum ErrorCode {
            $( $variant, )+
        }

        impl ErrorCode {
            /// Wire values in canonical schema order.
            pub const ALL: &'static [&'static str] = &[$( $wire ),+];

            /// Wire code string.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $( Self::$variant => $wire, )+
                }
            }

            /// Parse a wire code string.
            #[must_use]
            pub fn from_wire(code: &str) -> Option<Self> {
                match code {
                    $( $wire => Some(Self::$variant), )+
                    _ => None,
                }
            }
        }
    };
}

error_codes! {
    InvalidRequest = "invalid_request",
    PermissionDenied = "permission_denied",
    NotFound = "not_found",
    Conflict = "conflict",
    NoCloudAccount = "no_cloud_account",
    TooLarge = "too_large",
    Busy = "busy",
    Upgrading = "upgrading",
    BirthPending = "birth_pending",
    KeyFilling = "key_filling",
    SchemaAbsent = "schema_absent",
    NotRecordCreator = "not_record_creator",
    ExpectedStateMismatch = "expected_state_mismatch",
    Internal = "internal",
    VersionMismatch = "version_mismatch",
    ShareConfigurationUnconfirmed = "share_configuration_unconfirmed",
    PaymentRequired = "payment_required",
    InvalidShareConfiguration = "invalid_share_configuration",
    SchemaBlocked = "schema_blocked",
    ReadResourceLimit = "read_resource_limit",
    WriteResourceLimit = "write_resource_limit",
    CompactionBehind = "compaction_behind",
    StorageFull = "storage_full",
    CasConflict = "cas_conflict",
    FieldValueTooLarge = "field_value_too_large",
    UnknownFields = "unknown_fields",
    UdsWorkerQueueFull = "uds_worker_queue_full",
}

/// Runs in all, the first one included, of a call a client sends again after a retryable refusal.
pub const RETRY_ATTEMPTS: u32 = 4;
/// The wait before the second run when the node sent no `Retry-After`. It doubles on each run,
/// up to eight times this value.
pub const RETRY_FIRST_DELAY_MS: u64 = 50;
/// The longest `Retry-After` a client obeys.
pub const RETRY_MAX_WAIT_SECS: u64 = 10;

impl ErrorCode {
    /// True when the node refused before it changed anything and the same request can succeed
    /// after `Retry-After` with no other action: a busy, upgrading or still-starting node, a
    /// key that is still being filled, or a resource limit that clears by itself. A client
    /// sends the same request again, up to [`RETRY_ATTEMPTS`] runs in all. A transport failure
    /// (a timeout leaves a write's outcome unknown) is never sent again.
    #[must_use]
    pub const fn retryable(self) -> bool {
        matches!(
            self,
            Self::Busy
                | Self::Upgrading
                | Self::BirthPending
                | Self::KeyFilling
                | Self::SchemaBlocked
                | Self::WriteResourceLimit
                | Self::CompactionBehind
                | Self::UdsWorkerQueueFull
        )
    }

    /// Default code for a normalized HTTP status when no more specific code applies.
    #[must_use]
    pub const fn for_status(status: u16) -> Self {
        match normalize_status(status) {
            403 => Self::PermissionDenied,
            404 => Self::NotFound,
            400 | 405 => Self::InvalidRequest,
            409 => Self::Conflict,
            413 => Self::TooLarge,
            503 => Self::Busy,
            _ => Self::Internal,
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for ErrorCode {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ErrorCode".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let retryable: Vec<&str> = Self::ALL
            .iter()
            .copied()
            .filter(|code| Self::from_wire(code).is_some_and(Self::retryable))
            .collect();
        schemars::json_schema!({
            "type": "string",
            "enum": Self::ALL,
            "description": "Machine-readable refusal code. version_mismatch: the app declares another app API version than this node serves.",
            "x-lastdb-retryable": retryable,
            "x-lastdb-retry": {
                "attempts": RETRY_ATTEMPTS,
                "first_delay_ms": RETRY_FIRST_DELAY_MS,
                "max_wait_secs": RETRY_MAX_WAIT_SECS
            }
        })
    }
}

/// Why a `/v1/write` compare-and-set condition did not hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorReason {
    Exists,
    Absent,
    Revision,
}

impl ErrorReason {
    /// Wire values in canonical schema order.
    pub const ALL: &'static [&'static str] = &["exists", "absent", "revision"];

    /// Wire reason string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Exists => "exists",
            Self::Absent => "absent",
            Self::Revision => "revision",
        }
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for ErrorReason {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ErrorReason".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "enum": Self::ALL
        })
    }
}

// The detail types live in their own module; this path keeps them under `error`.
pub use crate::error_detail::*;

/// A refusal. code and message are always present. index is present when a write refusal
/// concerns one mutation. reason is present when a write condition failed. detail is the
/// structured body of a refusal that has one. index, reason and detail are omitted on status
/// 500. A share call with no cloud account is 409 no_cloud_account and the message is "this
/// node has no cloud account"; do not retry. The message "share configuration is not
/// confirmed" is 503 share_configuration_unconfirmed. A 409 conflict on a share call is only
/// the share revision conflict. A grant, remove_member, or publication_status call before
/// this database has published its first snapshot is 503 busy with Retry-After.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Error {
    pub code: ErrorCode,
    pub message: String,
    /// Zero-based position of the mutation this write refusal concerns. Omitted when the refusal is not about one mutation.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub index: Option<usize>,
    /// Why a write condition failed. exists: a create found a record. absent: a replace or a delete found none. revision: the record is at another revision. The message is mutation <index>: followed by one sentence for that reason, or the sentence alone when index is omitted.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "ErrorReason"))]
    pub reason: Option<ErrorReason>,
    /// The structured body of this refusal, when the node builds one.
    #[serde(
        default,
        deserialize_with = "crate::absent::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "ErrorDetail"))]
    pub detail: Option<Box<ErrorDetail>>,
}

impl Error {
    /// A refusal with only a code and a message.
    #[must_use]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            index: None,
            reason: None,
            detail: None,
        }
    }
}

/// The error body of every route at every error status, and the per-item `/v1/read` error entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ErrorEnvelope {
    pub error: Error,
}

impl From<Error> for ErrorEnvelope {
    fn from(error: Error) -> Self {
        Self { error }
    }
}

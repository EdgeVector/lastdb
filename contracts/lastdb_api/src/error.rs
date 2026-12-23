//! The one error envelope of every route, its closed error codes, and typed error detail.
//!
//! Every refusal on the app socket and on the owner socket, at every status (404
//! included), is one [`ErrorEnvelope`]. There is no plain-text error and no other error shape.

use serde::{Deserialize, Serialize};

macro_rules! error_codes {
    ($( $variant:ident = $wire:literal ),+ $(,)?) => {
        /// Machine-readable refusal code of `Error.code`. A node sends only the codes of this
        /// build's list; a client reads a code it does not know as [`ErrorCode::Unknown`] and
        /// decides a retry from `Error.retryable`.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        #[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
        pub enum ErrorCode {
            $( $variant, )+
            /// A code this build does not know: a newer node sent it. Never sent.
            #[serde(other, skip_serializing)]
            Unknown,
        }

        impl ErrorCode {
            /// Wire values in canonical schema order.
            pub const ALL: &'static [&'static str] = &[$( $wire ),+];

            /// Wire code string.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $( Self::$variant => $wire, )+
                    Self::Unknown => "unknown",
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
    CreationPending = "creation_pending",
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
    NeedsUpgrade = "needs_upgrade",
}

/// Runs in all, the first one included, of a call a client sends again after a retryable refusal.
pub const RETRY_ATTEMPTS: u32 = 4;
/// The wait before the second run when the node sent no `Retry-After`. It doubles on each run,
/// up to eight times this value.
pub const RETRY_FIRST_DELAY_MS: u64 = 50;
/// The longest `Retry-After` a client obeys, in milliseconds.
pub const RETRY_MAX_WAIT_MS: u64 = 10_000;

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
                | Self::CreationPending
                | Self::KeyFilling
                | Self::SchemaBlocked
                | Self::WriteResourceLimit
                | Self::CompactionBehind
        )
    }

    /// The HTTP status of a refusal with this code. Every code has exactly one status; the
    /// node answers with it and the OpenAPI snapshot documents it from here.
    #[must_use]
    pub const fn http_status(self) -> u16 {
        match self {
            Self::InvalidRequest
            | Self::KeyFilling
            | Self::InvalidShareConfiguration
            | Self::ReadResourceLimit
            | Self::UnknownFields => 400,
            Self::PaymentRequired => 402,
            Self::PermissionDenied | Self::NotRecordCreator => 403,
            Self::NotFound | Self::SchemaAbsent => 404,
            Self::Conflict
            | Self::NoCloudAccount
            | Self::ExpectedStateMismatch
            | Self::VersionMismatch
            | Self::CasConflict
            | Self::NeedsUpgrade => 409,
            Self::TooLarge | Self::FieldValueTooLarge => 413,
            Self::Busy
            | Self::Upgrading
            | Self::CreationPending
            | Self::ShareConfigurationUnconfirmed
            | Self::SchemaBlocked
            | Self::WriteResourceLimit
            | Self::CompactionBehind => 503,
            Self::StorageFull => 507,
            // Never sent; a client takes the status of the reply.
            Self::Internal | Self::Unknown => 500,
        }
    }

    /// Seconds for the `Retry-After` header of a refusal with this code. A refusal may name a
    /// longer wait (a rate limit does); it never names one for a code without a default here.
    #[must_use]
    pub const fn retry_after_secs(self) -> Option<u64> {
        match self {
            Self::Upgrading => Some(crate::limits::UPGRADING_RETRY_AFTER_MS.div_ceil(1000)),
            Self::CreationPending => Some(crate::limits::CREATION_PENDING_RETRY_SECS),
            Self::KeyFilling => Some(crate::limits::KEY_FILLING_RETRY_SECS),
            Self::SchemaBlocked | Self::Busy => Some(1),
            Self::WriteResourceLimit | Self::CompactionBehind => Some(2),
            Self::ShareConfigurationUnconfirmed => Some(crate::limits::SHARE_RETRY_AFTER_SECS),
            _ => None,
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
            "x-lastdb-open": true,
            "description": "Machine-readable refusal code. version_mismatch: the app declares another app API version than this node serves. The list grows: a client reads a code it does not know as unknown and decides a retry from Error.retryable.",
            "x-lastdb-retryable": retryable,
            "x-lastdb-retry": {
                "attempts": RETRY_ATTEMPTS,
                "first_delay_ms": RETRY_FIRST_DELAY_MS,
                "max_wait_ms": RETRY_MAX_WAIT_MS,
                "timeout_ms": crate::limits::DEFAULT_CALL_TIMEOUT_MS
            }
        })
    }
}

/// Why a `/app/v6/write` compare-and-set condition did not hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub enum ErrorReason {
    Exists,
    Absent,
    Revision,
    /// A value this build does not know: a newer node sent it. Never sent; refused in a request.
    #[serde(other, skip_serializing)]
    Unknown,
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
            Self::Unknown => "unknown",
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
            "enum": Self::ALL,
            "x-lastdb-open": true
        })
    }
}

// The detail types live in their own module; this path keeps them under `error`.
pub use crate::error_detail::*;

/// A refusal. code, message and retryable are always present; retry_after_ms is present when
/// the node names a wait. index is present when a write refusal
/// concerns one mutation. reason is present when a write condition failed. detail is the
/// structured body of a refusal that has one. index, reason and detail are omitted on status
/// 500. A share call with no cloud account is 409 no_cloud_account and the message is "this
/// node has no cloud account"; do not retry. The message "share configuration is not
/// confirmed" is 503 share_configuration_unconfirmed, and so is
/// "signed grant was not confirmed". A 409 conflict on a share call is only
/// the share revision conflict. A grant, remove_member, or publication_status call before
/// this database has published its first snapshot is 503 busy with Retry-After.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct Error {
    pub code: ErrorCode,
    pub message: String,
    /// True when the node refused before it changed anything and the same request can pass
    /// after `retry_after_ms`. A client decides a retry from this member alone, also for a code
    /// it does not know.
    pub retryable: bool,
    /// The wait before a retry, in milliseconds. Present when `retryable` is true and the node
    /// names a wait; the `Retry-After` header carries the same wait in seconds, rounded up.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub retry_after_ms: Option<u64>,
    /// The id the node gave this request in its log, when it gives one.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub request_id: Option<String>,
    /// Zero-based position of the mutation this write refusal concerns. Omitted when the refusal is not about one mutation.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub index: Option<usize>,
    /// Why a write condition failed. exists: a create found a record. absent: a replace or a delete found none. revision: the record is at another revision. The message is mutation <index>: followed by one sentence for that reason, or the sentence alone when index is omitted.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ErrorReason"))]
    pub reason: Option<ErrorReason>,
    /// The structured body of this refusal, when the node builds one.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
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
            retryable: code.retryable(),
            retry_after_ms: code
                .retry_after_secs()
                .filter(|_| code.retryable())
                .map(|seconds| seconds * 1000),
            request_id: None,
            index: None,
            reason: None,
            detail: None,
        }
    }
}

/// The error body of every route at every error status, and the per-item `/app/v6/read` error entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct ErrorEnvelope {
    /// Always `error`. It tells a refusal apart from the other kinds of a read result.
    pub kind: EnvelopeKindError,
    pub error: Error,
}

crate::define_literal_tag!(const EnvelopeKindError = "error");

impl From<Error> for ErrorEnvelope {
    fn from(error: Error) -> Self {
        Self {
            kind: EnvelopeKindError,
            error,
        }
    }
}

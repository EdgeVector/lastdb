//! Canonical App API error codes, reasons, status normalization, and error envelope.

use serde::{Deserialize, Serialize};

/// The HTTP statuses the app API answers with. Every other status maps onto one of them.
#[must_use]
pub const fn normalize_status(status: u16) -> u16 {
    match status {
        400 | 422 => 400,
        401 | 403 => 403,
        404 => 404,
        409 => 409,
        413 => 413,
        423 | 429 | 503 => 503,
        507 => 507,
        _ => 500,
    }
}

/// Machine-readable refusal code of `Error.code`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    InvalidRequest,
    PermissionDenied,
    NotFound,
    Conflict,
    NoCloudAccount,
    TooLarge,
    Busy,
    Upgrading,
    BirthPending,
    FirstSnapshotPending,
    KeyFilling,
    SchemaAbsent,
    NotRecordCreator,
    ExpectedStateMismatch,
    Internal,
}

impl ErrorCode {
    /// Wire values in canonical schema order.
    pub const ALL: &'static [&'static str] = &[
        "invalid_request",
        "permission_denied",
        "not_found",
        "conflict",
        "no_cloud_account",
        "too_large",
        "busy",
        "upgrading",
        "birth_pending",
        "first_snapshot_pending",
        "key_filling",
        "schema_absent",
        "not_record_creator",
        "expected_state_mismatch",
        "internal",
    ];

    /// Wire code string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRequest => "invalid_request",
            Self::PermissionDenied => "permission_denied",
            Self::NotFound => "not_found",
            Self::Conflict => "conflict",
            Self::NoCloudAccount => "no_cloud_account",
            Self::TooLarge => "too_large",
            Self::Busy => "busy",
            Self::Upgrading => "upgrading",
            Self::BirthPending => "birth_pending",
            Self::FirstSnapshotPending => "first_snapshot_pending",
            Self::KeyFilling => "key_filling",
            Self::SchemaAbsent => "schema_absent",
            Self::NotRecordCreator => "not_record_creator",
            Self::ExpectedStateMismatch => "expected_state_mismatch",
            Self::Internal => "internal",
        }
    }

    /// Default code for a normalized HTTP status when no more specific code applies.
    #[must_use]
    pub const fn for_status(status: u16) -> Self {
        match normalize_status(status) {
            400 => Self::InvalidRequest,
            403 => Self::PermissionDenied,
            404 => Self::NotFound,
            409 => Self::Conflict,
            413 => Self::TooLarge,
            503 => Self::Busy,
            _ => Self::Internal,
        }
    }

    /// Parse a wire code string.
    #[must_use]
    pub const fn from_wire(code: &str) -> Option<Self> {
        let mut index = 0;
        while index < WIRE_CODES.len() {
            if eq_wire(code, WIRE_CODES[index].0) {
                return Some(WIRE_CODES[index].1);
            }
            index += 1;
        }
        None
    }
}

/// Wire spellings in the same order as [`ErrorCode::ALL`] and [`ErrorCode::as_str`].
const WIRE_CODES: &[(&str, ErrorCode)] = &[
    ("invalid_request", ErrorCode::InvalidRequest),
    ("permission_denied", ErrorCode::PermissionDenied),
    ("not_found", ErrorCode::NotFound),
    ("conflict", ErrorCode::Conflict),
    ("no_cloud_account", ErrorCode::NoCloudAccount),
    ("too_large", ErrorCode::TooLarge),
    ("busy", ErrorCode::Busy),
    ("upgrading", ErrorCode::Upgrading),
    ("birth_pending", ErrorCode::BirthPending),
    ("first_snapshot_pending", ErrorCode::FirstSnapshotPending),
    ("key_filling", ErrorCode::KeyFilling),
    ("schema_absent", ErrorCode::SchemaAbsent),
    ("not_record_creator", ErrorCode::NotRecordCreator),
    ("expected_state_mismatch", ErrorCode::ExpectedStateMismatch),
    ("internal", ErrorCode::Internal),
];

const fn eq_wire(left: &str, right: &str) -> bool {
    let (left, right) = (left.as_bytes(), right.as_bytes());
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// `ALL`, `as_str`, and `from_wire` name the same codes. The compiler runs this on every build.
const fn wire_tables_agree() {
    assert!(WIRE_CODES.len() == ErrorCode::ALL.len());
    let mut index = 0;
    while index < WIRE_CODES.len() {
        let (code, variant) = WIRE_CODES[index];
        assert!(eq_wire(code, ErrorCode::ALL[index]));
        assert!(eq_wire(code, variant.as_str()));
        index += 1;
    }
}

const _: () = wire_tables_agree();

#[cfg(feature = "schema")]
impl schemars::JsonSchema for ErrorCode {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ErrorCode".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "enum": Self::ALL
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
    fn inline_schema() -> bool {
        true
    }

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

/// code and message are always present. index is present when a write refusal concerns one mutation. reason is present when a write condition failed. Both are omitted on status 500. Other properties are allowed. A structured node error is placed in message as text; the reply does not keep the original JSON. A share call with no cloud account is 409 no_cloud_account and the message is "this node has no cloud account"; do not retry. The message "share configuration is not confirmed" is 503 busy when the node is connected, or when the saved cloud credentials could not be read or verified, and the service answer could not be confirmed. A 409 conflict on a share call is only the share revision conflict. A grant, remove_member, or publication_status call before this database has published its first snapshot is 503 first_snapshot_pending with Retry-After. Authority entries stay unsigned until that snapshot, and the same call succeeds after it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Error {
    pub code: ErrorCode,
    pub message: String,
    /// Zero-based position of the mutation this write refusal concerns. Omitted when the refusal is not about one mutation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "usize"))]
    pub index: Option<usize>,
    /// Why a write condition failed. exists: a create found a record. absent: a replace or a delete found none. revision: the record is at another revision. The message is mutation <index>: followed by one sentence for that reason, or the sentence alone when index is omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "ErrorReason"))]
    pub reason: Option<ErrorReason>,
}

/// Whole-request refusal envelope or per-item `/v1/read` error entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ErrorEnvelope {
    pub error: Error,
}

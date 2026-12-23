//! The one refusal of the LastDB Cloud API: [`CloudApiError`] with an open [`CloudErrorCode`].
//!
//! A route declares this type for each JSON refusal status. A client decodes the declared body
//! and matches `code`. It never matches the text of `message`, and it never infers a meaning
//! from an undeclared response. A refusal body that is not this type (an answer written by a
//! gateway in front of the service, for example) is undeclared: the client reports the status
//! and reads nothing else from it ([`crate::decode::CloudReplyError::Undeclared`]).
//!
//! Retry rule: a client sends the same request again when `retryable` is true, after
//! `retry_after_ms` (the `Retry-After` header carries the same wait in seconds, rounded up).
//! A code this build does not know reads as [`CloudErrorCode::Unknown`]; the client then
//! decides by the HTTP status alone: 429 and 503 are retried, every other status is not
//! ([`retry_by_status`]).
//!
//! Status rule (the rule of the app and owner API): a request body, header or field that is
//! malformed is 400 `invalid_request`, never 422.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

macro_rules! cloud_error_codes {
    ($($variant:ident => $wire:literal,)+) => {
        /// Every refusal code of the LastDB Cloud API. The list grows: a code this build does
        /// not know reads as [`CloudErrorCode::Unknown`], and the client decides a retry by
        /// the HTTP status ([`retry_by_status`]). One code is one snake_case spelling.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum CloudErrorCode {
            $(
                #[serde(rename = $wire)]
                $variant,
            )+
            /// A code this build does not know: a newer service sent it. Never sent.
            #[serde(other, skip_serializing)]
            Unknown,
        }

        impl CloudErrorCode {
            /// Every code a service sends, in declaration order.
            pub const ALL: &'static [Self] = &[$(Self::$variant,)+];
            /// Every wire spelling, in declaration order.
            pub const WIRE: &'static [&'static str] = &[$($wire,)+];

            /// The wire spelling. [`CloudErrorCode::Unknown`] is `unknown` and is never sent.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::Unknown => "unknown",
                }
            }
        }
    };
}

cloud_error_codes! {
    // The API key is missing, unknown, deactivated or of the wrong kind, or a registration
    // signature does not verify (`field` `signature`).
    AuthFailed => "auth_failed",
    // The operation needs an account with an active paid subscription.
    PaidAccountRequired => "paid_account_required",
    // The caller may not do this. `field` names what refused.
    Forbidden => "forbidden",
    // No such route or object.
    NotFound => "not_found",
    // The request conflicts with the current state: a registration nonce already used
    // (`field` `nonce`), an `Idempotency-Key` already used with another body (`field`
    // `idempotency_key`), or a credit above the cleared earnings.
    Conflict => "conflict",
    // Mailbox: the write-once object, or the voucher hash, already exists.
    AlreadyExists => "already_exists",
    // The request, or the field named by `field`, is invalid. A registration timestamp outside
    // the clock window is `field` `timestamp`, and the reply carries the service clock in the
    // `Date` header.
    InvalidRequest => "invalid_request",
    // Mailbox: the hourly upload count is spent; retryable after `retry_after_ms`. A service
    // older than `quota_exceeded` also sends this code, with `field` `quota.bytes` and
    // `retryable` false, for a spent storage quota; a client reads that pair as
    // `quota_exceeded` ([`CloudApiError::is_quota_exceeded`]).
    RateLimited => "rate_limited",
    // Mailbox: the account's storage quota is spent (HTTP 403, `field` `quota.bytes`). Never
    // retried: the same request succeeds only after stored objects expire or are deleted.
    QuotaExceeded => "quota_exceeded",
    // The service failed. Not a client error, and not retried.
    Internal => "internal",
    // The service or a dependency is busy or not available, a store write lost a race, for
    // example. Retryable after `retry_after_ms`.
    Unavailable => "unavailable",
    // App registry: the app manifest declares another app API version than the listing.
    AppApiVersionMismatch => "app_api_version_mismatch",
    // App registry: no app of this id is registered to the calling account.
    AppNotFound => "app_not_found",
    // App registry: the app manifest in the published source is not a valid manifest.
    InvalidAppManifest => "invalid_app_manifest",
    // App registry: the account has no listing for this app, channel and app API version.
    ListingNotFound => "listing_not_found",
    // App registry: the account has no listing of this app version.
    VersionNotFound => "version_not_found",
    // App registry: the statement is signed by a publisher key that is not the app's current
    // one. The owner read of the app names the current key.
    StalePublisherKey => "stale_publisher_key",
}

impl CloudErrorCode {
    /// True when the service refused before it changed anything and the same request can
    /// succeed after the wait with no other action.
    #[must_use]
    pub const fn retryable(self) -> bool {
        matches!(self, Self::RateLimited | Self::Unavailable)
    }
}

impl std::fmt::Display for CloudErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(feature = "schema")]
impl JsonSchema for CloudErrorCode {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "CloudErrorCode".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let retryable: Vec<&str> = Self::ALL
            .iter()
            .filter(|code| code.retryable())
            .map(|code| code.as_str())
            .collect();
        schemars::json_schema!({
            "type": "string",
            "enum": Self::WIRE,
            "x-lastdb-open": true,
            "x-lastdb-retryable": retryable,
            "description": "Machine-readable refusal code. The list grows: a client reads a code it does not know as unknown and decides a retry by the HTTP status (429 and 503 are retried)."
        })
    }
}

/// The HTTP statuses a client retries when the refusal code is one it does not know, or the
/// body is not a declared refusal.
pub const RETRY_STATUSES: [u16; 2] = [429, 503];
/// Runs in all, the first one included, of a request a client sends again after a retryable
/// refusal.
pub const RETRY_ATTEMPTS: u32 = 3;
/// The wait before a retry when the service named none, in milliseconds.
pub const RETRY_DEFAULT_DELAY_MS: u64 = 1_000;
/// The longest wait a client obeys, in milliseconds.
pub const RETRY_MAX_WAIT_MS: u64 = 30_000;
/// The header that carries the wait before a retry, in whole seconds. Sent with every
/// refusal that has `retry_after_ms`.
pub const RETRY_AFTER_HEADER: &str = "Retry-After";
/// The header that carries the service clock (RFC 9110 HTTP-date). Sent with a refusal of a
/// timestamp outside the clock window (`field` `timestamp`).
pub const DATE_HEADER: &str = "Date";

/// Whether a client retries a reply of `status` whose refusal it cannot read by code.
#[must_use]
pub fn retry_by_status(status: u16) -> bool {
    RETRY_STATUSES.contains(&status)
}

/// The refusal body for a route-declared JSON error response.
///
/// `code` decides what a client does. `field` names the request field or the check that
/// refused, from a fixed set per route (for example [`crate::mailbox::QUOTA_BYTES_FIELD`]).
/// `message` is text for a person; a client shows it and never matches it. A reader ignores
/// a member it does not know.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct CloudApiError {
    /// The refusal.
    pub code: CloudErrorCode,
    /// Text for a person. Always sent; a reader takes an absent one as empty.
    #[serde(default)]
    pub message: String,
    /// True when the same request can succeed after `retry_after_ms`. Always sent; a reader
    /// takes an absent one as false and then decides by the HTTP status.
    #[serde(default)]
    pub retryable: bool,
    /// The wait before a retry, in milliseconds. Present when `retryable` is true and the
    /// service names a wait; the `Retry-After` header carries the same wait in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    /// The id the service gave this request in its log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// The request field or the check that refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    /// App registry: which publish check refused (`signature`, `account`, ...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<String>,
}

/// Longest text of a refusal that a client shows.
pub const MAX_ERROR_TEXT_BYTES: usize = 256;

impl CloudApiError {
    /// A refusal with `code` and `message`; `retryable` follows the code.
    #[must_use]
    pub fn new(code: CloudErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: code.retryable(),
            retry_after_ms: None,
            request_id: None,
            field: None,
            check: None,
        }
    }

    /// The same refusal naming `field`.
    #[must_use]
    pub fn with_field(mut self, field: impl Into<String>) -> Self {
        self.field = Some(field.into());
        self
    }

    /// The same refusal with the wait before a retry. Only a retryable refusal names one.
    #[must_use]
    pub fn with_retry_after_ms(mut self, wait_ms: u64) -> Self {
        if self.retryable {
            self.retry_after_ms = Some(wait_ms);
        }
        self
    }

    /// The same refusal with the id of the request in the service log.
    #[must_use]
    pub fn with_request_id(mut self, request_id: impl Into<String>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    /// The `Retry-After` header value for this refusal: whole seconds, rounded up.
    #[must_use]
    pub fn retry_after_secs(&self) -> Option<u64> {
        self.retry_after_ms.map(|wait| wait.div_ceil(1000))
    }

    /// Whether a client sends the same request again after a reply of `status` with this body.
    /// An unrecognized code is decided by the status alone; `retryable` counts only for a
    /// recognized code.
    #[must_use]
    pub fn should_retry(&self, status: u16) -> bool {
        if self.is_quota_exceeded() {
            // A spent storage quota is final, whatever `retryable` or the status says.
            return false;
        }
        if self.code == CloudErrorCode::Unknown {
            return retry_by_status(status);
        }
        self.retryable
    }

    /// Whether this refusal says the account's storage quota is spent: code `quota_exceeded`,
    /// or the older form a deployed mailbox still sends, `rate_limited` with `field`
    /// [`crate::mailbox::QUOTA_BYTES_FIELD`]. A client reads both the same way and never
    /// retries either.
    #[must_use]
    pub fn is_quota_exceeded(&self) -> bool {
        match self.code {
            CloudErrorCode::QuotaExceeded => true,
            CloudErrorCode::RateLimited => {
                self.field.as_deref() == Some(crate::mailbox::QUOTA_BYTES_FIELD)
            }
            _ => false,
        }
    }

    /// The text for a person. `None` when it is empty, longer than [`MAX_ERROR_TEXT_BYTES`] or
    /// holds a control character.
    #[must_use]
    pub fn text(&self) -> Option<&str> {
        Some(self.message.trim()).filter(|text| {
            !text.is_empty()
                && text.len() <= MAX_ERROR_TEXT_BYTES
                && !text.chars().any(char::is_control)
        })
    }
}

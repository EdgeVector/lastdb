//! The one refusal of the LastDB Cloud API: [`CloudApiError`] with a closed [`CloudErrorCode`].
//!
//! Every non-2xx JSON answer of every route in [`crate::route::ROUTES`] is this type. A client
//! decodes it and matches `code`. It never matches the text of `error` or `message`, and it
//! never infers a meaning from the HTTP status alone. A non-2xx body that is not this type
//! (an answer written by a gateway in front of the service, for example) is an undeclared
//! refusal: the client reports the status and reads nothing else from it
//! ([`crate::decode::CloudReplyError::Undeclared`]).

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

macro_rules! cloud_error_codes {
    ($($variant:ident => $wire:literal,)+) => {
        /// Every refusal code of the LastDB Cloud API. The list is closed: a code that is not
        /// here does not decode.
        ///
        /// The wire spellings are the ones the services answer. The account API spells its
        /// codes in capitals, the mailbox and the app registry in lower case; one code is one
        /// spelling.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[cfg_attr(feature = "schema", derive(JsonSchema))]
        pub enum CloudErrorCode {
            $(
                #[serde(rename = $wire)]
                $variant,
            )+
        }

        impl CloudErrorCode {
            /// Every code, in declaration order.
            pub const ALL: &'static [Self] = &[$(Self::$variant,)+];

            /// The wire spelling.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire,)+
                }
            }
        }
    };
}

cloud_error_codes! {
    // Account API (registration, payments, developer keys, earnings) and the mailbox key check:
    // the API key is missing, unknown, deactivated or of the wrong kind.
    AuthFailed => "AUTH_FAILED",
    // The operation needs an account with an active paid subscription.
    PaidAccountRequired => "PAID_ACCOUNT_REQUIRED",
    // Account API: the named account object does not exist.
    AccountNotFound => "NOT_FOUND",
    // Account API: the request conflicts with the current state of the account.
    AccountConflict => "CONFLICT",
    // Account API: the request body or a field of it is invalid.
    ValidationError => "VALIDATION_ERROR",
    // Account API: the service failed. Not a client error.
    InternalError => "INTERNAL_ERROR",
    // Account API: a dependency of the service is not available. Retry later.
    ServiceUnavailable => "SERVICE_UNAVAILABLE",
    // Mailbox and app registry: the request, or the field named by `field`, is invalid.
    InvalidRequest => "invalid_request",
    // Mailbox: the hourly upload count or the storage quota (`field` `quota.bytes`) is spent.
    RateLimited => "rate_limited",
    // Mailbox: the write-once object, or the voucher hash, already exists.
    AlreadyExists => "already_exists",
    // Mailbox and app registry: the caller may not do this. `field` names what refused.
    Forbidden => "forbidden",
    // Mailbox and app registry: the service failed or a dependency is not available.
    Unavailable => "unavailable",
    // Mailbox and app registry: no such route or object.
    NotFound => "not_found",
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

impl std::fmt::Display for CloudErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The refusal body of every LastDB Cloud API route, at every non-2xx status.
///
/// `code` decides what a client does. `field` names the request field or the check that
/// refused, from a fixed set per route (for example [`crate::mailbox::QUOTA_BYTES_FIELD`]).
/// `error` and `message` are text for a person; a client shows them and never matches them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CloudApiError {
    /// The refusal, from the closed list.
    pub code: CloudErrorCode,
    /// Always `false` when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ok: Option<bool>,
    /// Text for a person.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Text for a person. The mailbox routes repeat `error` here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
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
    /// A refusal with `code` and nothing else.
    #[must_use]
    pub const fn new(code: CloudErrorCode) -> Self {
        Self {
            code,
            ok: None,
            error: None,
            message: None,
            field: None,
            check: None,
        }
    }

    /// The text for a person: `error`, else `message`. `None` when it is empty, longer than
    /// [`MAX_ERROR_TEXT_BYTES`] or holds a control character.
    #[must_use]
    pub fn text(&self) -> Option<&str> {
        self.error
            .as_deref()
            .or(self.message.as_deref())
            .map(str::trim)
            .filter(|text| {
                !text.is_empty()
                    && text.len() <= MAX_ERROR_TEXT_BYTES
                    && !text.chars().any(char::is_control)
            })
    }
}

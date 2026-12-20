//! Wire DTOs and path constants for LastDB Cloud account registration, billing, and developer
//! API keys.
//!
//! A request object is closed: an unknown member is refused (400 `invalid_request`). A reply
//! object is open: a reader ignores a member it does not know, and an enum value it does not
//! know reads as `unknown`.
//!
//! An API key is opaque to a client: it is a token of at most [`MAX_API_KEY_BYTES`] visible
//! ASCII characters ([`is_api_key`]). A client never reads a tag or a length out of it. A key
//! prefix is the leading characters of the key followed by `...` ([`key_has_prefix`]).
//!
//! The Stripe webhook and the developer key check of the app registry are internal routes of
//! LastDB Cloud, not part of this client contract.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

mod register;

pub use register::{
    is_idempotency_key, is_register_nonce, register_message, register_signed_bytes,
    CliRegisterRequest, CliRegisterResponse, IDEMPOTENCY_KEEP_SECS, IDEMPOTENCY_KEY_FIELD,
    IDEMPOTENCY_KEY_HEADER, REGISTER_LABEL, REGISTER_NONCE_KEEP_SECS, REGISTER_SKEW_SECS,
};

/// Device self-registration endpoint (`POST`).
pub const CLI_REGISTER_PATH: &str = cloud_path!("/auth/cli/register");
/// Earliest eligibility for retirement after a verified failed renewal.
/// Requires continuous nonpayment and a fresh check before the claim.
pub const NONPAYMENT_RETENTION_MS: u64 = 30 * 86_400_000;
/// Subscription status endpoint (`GET`).
pub const PAYMENTS_STATUS_PATH: &str = cloud_path!("/auth/payments/status");
/// Stripe hosted checkout session endpoint (`POST`).
pub const PAYMENTS_CHECKOUT_PATH: &str = cloud_path!("/auth/payments/checkout");
/// Stripe hosted billing portal endpoint (`POST`).
pub const PAYMENTS_PORTAL_PATH: &str = cloud_path!("/auth/payments/portal");
/// Developer API keys: issue (`POST`) and list (`GET`).
pub const DEVELOPER_API_KEYS_PATH: &str = cloud_path!("/developer/api-keys");
/// One developer API key, by its prefix: revoke (`DELETE`, no body).
pub const DEVELOPER_API_KEY_PATH_TEMPLATE: &str = cloud_path!("/developer/api-keys/{prefix}");
/// Anonymous usage event ingest endpoint (`POST`).
pub const USAGE_PATH: &str = cloud_path!("/usage");
/// Developer Origin App earnings summary endpoint (`GET`).
pub const DEVELOPER_EARNINGS_PATH: &str = cloud_path!("/developer/earnings");
/// Developer LastDB Cloud billing credit application endpoint (`POST`).
pub const DEVELOPER_EARNINGS_CREDIT_PATH: &str = cloud_path!("/developer/earnings/credit");

/// Default client limit for account and billing replies, including refusals.
pub const MAX_AUTH_JSON_BYTES: usize = 65_536;
/// A successful developer key inventory includes revoked metadata as well as active rows.
/// Bound this reply separately from individual account acknowledgements.
pub const MAX_DEVELOPER_KEY_LIST_JSON_BYTES: usize = 6 * 1024 * 1024;

/// Longest API key a client accepts or stores.
pub const MAX_API_KEY_BYTES: usize = 128;
/// Longest key prefix, `...` included.
pub const MAX_KEY_PREFIX_BYTES: usize = 64;

/// True when `key` is an API key: 1 to [`MAX_API_KEY_BYTES`] visible ASCII characters.
#[must_use]
pub fn is_api_key(key: &str) -> bool {
    (1..=MAX_API_KEY_BYTES).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic())
}

/// True when `prefix` is a key prefix: 1 to [`MAX_KEY_PREFIX_BYTES`] characters of
/// `A-Z a-z 0-9 _ - . ~` that end in `...`. It is also a path segment as written.
#[must_use]
pub fn is_key_prefix(prefix: &str) -> bool {
    prefix.len() <= MAX_KEY_PREFIX_BYTES
        && prefix.len() > 3
        && prefix.ends_with("...")
        && prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'~'))
}

/// True when `key` starts with the leading characters `prefix` names.
#[must_use]
pub fn key_has_prefix(key: &str, prefix: &str) -> bool {
    is_key_prefix(prefix)
        && prefix
            .strip_suffix("...")
            .is_some_and(|lead| !lead.is_empty() && key.starts_with(lead))
}

/// The path of one developer API key ([`DEVELOPER_API_KEY_PATH_TEMPLATE`]). `None` when
/// `prefix` is not a key prefix.
#[must_use]
pub fn developer_api_key_path(prefix: &str) -> Option<String> {
    is_key_prefix(prefix).then(|| DEVELOPER_API_KEY_PATH_TEMPLATE.replace("{prefix}", prefix))
}

/// Empty JSON object body (`{}`) sent to POST endpoints with no parameters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct EmptyRequest {}

/// Request body for `POST /v5/auth/payments/checkout`.
///
/// `{}` starts a normal checkout; setting `origin_app` attributes the $1/month Origin App share.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PaymentCheckoutRequest {
    /// Optional publicly listed registry app id (`[a-z0-9-]{1,40}`) credited as Origin App.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_app: Option<String>,
    /// Anonymous usage link, sent only when this home has usage counts on (docs/privacy.md).
    /// LastDB Cloud passes it to Stripe as metadata, never stores it in the account, and uses
    /// it for the one event `cloud_subscription_active`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<UsageLink>,
}

/// The fields of a usage event envelope that LastDB Cloud cannot know itself.
/// Every value is checked against the `usage_events` allowlist; none is free text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UsageLink {
    /// The random install id (UUID v4) of this home's usage counts.
    pub install_id: String,
    /// LastDB version of the node.
    pub version: String,
    /// `stable`, `nightly` or `dev`.
    pub channel: String,
    /// `macos` or `linux`.
    pub os: String,
    /// Major OS version.
    pub os_major: u64,
    /// `arm64` or `x86_64`.
    pub arch: String,
}

/// The state of an account's LastDB Cloud subscription.
///
/// The list grows: a value this build does not know reads as [`SubscriptionStatus::Unknown`],
/// which a client shows and treats as not paid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionStatus {
    /// No subscription was ever started.
    None,
    /// A Checkout was started and is not complete.
    Pending,
    /// Paid and current.
    Active,
    /// In a trial period.
    Trialing,
    /// A payment failed; Stripe is retrying it.
    PastDue,
    /// Payments failed and Stripe stopped retrying.
    Unpaid,
    /// Ended.
    Canceled,
    /// The first payment is not complete.
    Incomplete,
    /// The first payment was never completed.
    IncompleteExpired,
    /// The Checkout ended without a payment.
    CheckoutExpired,
    /// Payments are not available in this environment.
    Unavailable,
    /// A value this build does not know. A service sends `unknown` for a state it cannot name.
    #[serde(other)]
    Unknown,
}

impl SubscriptionStatus {
    /// Every value, in declaration order.
    pub const ALL: &'static [Self] = &[
        Self::None,
        Self::Pending,
        Self::Active,
        Self::Trialing,
        Self::PastDue,
        Self::Unpaid,
        Self::Canceled,
        Self::Incomplete,
        Self::IncompleteExpired,
        Self::CheckoutExpired,
        Self::Unavailable,
        Self::Unknown,
    ];

    /// The wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Pending => "pending",
            Self::Active => "active",
            Self::Trialing => "trialing",
            Self::PastDue => "past_due",
            Self::Unpaid => "unpaid",
            Self::Canceled => "canceled",
            Self::Incomplete => "incomplete",
            Self::IncompleteExpired => "incomplete_expired",
            Self::CheckoutExpired => "checkout_expired",
            Self::Unavailable => "unavailable",
            Self::Unknown => "unknown",
        }
    }

    /// The value of a wire spelling; [`SubscriptionStatus::Unknown`] for one this build does not
    /// know.
    #[must_use]
    pub fn from_wire(value: &str) -> Self {
        Self::ALL
            .iter()
            .copied()
            .find(|status| status.as_str() == value)
            .unwrap_or(Self::Unknown)
    }
}

impl std::fmt::Display for SubscriptionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(feature = "schema")]
impl JsonSchema for SubscriptionStatus {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SubscriptionStatus".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let names: Vec<&str> = Self::ALL.iter().map(|status| status.as_str()).collect();
        schemars::json_schema!({
            "type": "string",
            "enum": names,
            "x-lastdb-open": true,
            "description": "Subscription state. none: never started. pending: a Checkout is open. active: paid and current. trialing: in a trial. past_due: a payment failed and is retried. unpaid: retries stopped. canceled: ended. incomplete: the first payment is not complete. incomplete_expired: it was never completed. checkout_expired: the Checkout ended unpaid. unavailable: payments are off in this environment. unknown: a state the service cannot name. The list grows: a client reads a value it does not know as unknown and treats it as not paid."
        })
    }
}

/// 2xx response body for `GET /v5/auth/payments/status`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct PaymentStatusResponse {
    /// 32 lowercase hex account id.
    pub account_id: String,
    /// Whether payments are configured in this environment.
    pub configured: bool,
    /// The subscription state.
    pub status: SubscriptionStatus,
    /// Whether a Checkout may start now.
    pub can_checkout: bool,
    /// Whether the billing portal may open now.
    pub can_manage: bool,
    /// Whether a person must review this account before it can pay.
    pub review_required: bool,
    /// Cloud transfers are suspended for nonpayment, even during a replacement checkout.
    #[serde(default)]
    pub payment_failed: bool,
    /// Earliest cloud deletion eligibility in Unix milliseconds, or zero without a known deadline.
    #[serde(default)]
    pub billing_after_ms: u64,
}

/// 2xx response body for `POST /v5/auth/payments/checkout` and `POST /v5/auth/payments/portal`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct PaymentHostedUrlResponse {
    /// The Stripe hosted page.
    pub url: String,
}

/// Request body for `POST /v5/developer/api-keys`.
///
/// All fields are optional: `{}` mints a general developer key, and setting
/// `delegate_key` (with optional `app_id`) binds a delegated CI publish key.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperKeyCreateRequest {
    /// Optional canonical base64 32-byte Ed25519 delegate verifying key bound to this API key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_key: Option<String>,
    /// Optional app id scope (`[a-z0-9-]{1,40}`) restricting registry operations for this key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
}

/// 2xx response body for `POST /v5/developer/api-keys`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct DeveloperKeyCreateResponse {
    /// The new developer API key. Opaque ([`is_api_key`]); shown once.
    pub key: String,
    /// The key's prefix ([`key_has_prefix`]), its name in the list and in a revoke.
    pub prefix: String,
    /// UTC Unix timestamp in seconds when the key was created.
    pub created_at: i64,
    /// Bound delegate Ed25519 verifying key when created for delegated CI publishing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_key: Option<String>,
    /// Optional app id scope when bound to one app.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
}

/// One key metadata row inside [`DeveloperKeyListResponse`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct DeveloperKeyRow {
    /// The key's prefix.
    pub prefix: String,
    /// UTC Unix timestamp in seconds when the key was created.
    pub created_at: i64,
    /// UTC Unix timestamp in seconds of the key's last use, when it was used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used_at: Option<i64>,
    /// False once the key is revoked. A revoked key stays listed for 7 days.
    pub is_active: bool,
    /// Bound delegate Ed25519 verifying key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_key: Option<String>,
    /// App id scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
}

/// 2xx response body for `GET /v5/developer/api-keys`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct DeveloperKeyListResponse {
    /// The account's developer keys, active and recently revoked.
    pub items: Vec<DeveloperKeyRow>,
    /// The cursor of the next page. Always absent today: one page holds every key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// 2xx response body for `GET /v5/developer/earnings`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct DeveloperEarningsResponse {
    pub origin_referrals: u64,
    pub origin_invoices_credited: u64,
    pub total_earned_cents: u64,
    pub pending_cents: u64,
    pub cleared_cents: u64,
    pub credited_cents: u64,
    pub clawed_back_cents: u64,
    pub clearing_hold_days: u64,
}

/// Request body for `POST /v5/developer/earnings/credit`.
///
/// `{}` applies all available cleared cents; setting `amount_cents` applies an exact amount.
/// Send an [`IDEMPOTENCY_KEY_HEADER`] so a retry does not apply a second credit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperBillCreditRequest {
    /// Optional exact amount in USD cents (>= 100) to apply toward this account's LastDB Cloud bill.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amount_cents: Option<u64>,
}

/// 2xx response body for `POST /v5/developer/earnings/credit`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct DeveloperBillCreditResponse {
    pub credit_id: String,
    pub amount_cents: u64,
    pub remaining_cleared_cents: u64,
}

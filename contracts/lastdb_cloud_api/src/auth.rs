//! Wire DTOs and path constants for LastDB Cloud account auth, billing, and developer API keys.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Device self-registration endpoint (`POST`).
pub const CLI_REGISTER_PATH: &str = "/api/auth/cli/register";
/// Subscription status endpoint (`GET`).
pub const PAYMENTS_STATUS_PATH: &str = "/api/auth/payments/status";
/// Stripe hosted checkout session endpoint (`POST`).
pub const PAYMENTS_CHECKOUT_PATH: &str = "/api/auth/payments/checkout";
/// Stripe hosted billing portal endpoint (`POST`).
pub const PAYMENTS_PORTAL_PATH: &str = "/api/auth/payments/portal";
/// Stripe thin-notification webhook endpoint (`POST`).
pub const PAYMENTS_WEBHOOK_PATH: &str = "/api/auth/payments/webhook";
/// Developer API keys CRUD endpoint (`POST`, `GET`, `DELETE`).
pub const DEVELOPER_API_KEYS_PATH: &str = "/api/developer/api-keys";
/// Developer API key validation endpoint used by the app registry (`POST`).
pub const DEVELOPER_VALIDATE_KEY_PATH: &str = "/api/developer/validate-key";
/// Anonymous usage event ingest endpoint (`POST`).
pub const USAGE_PATH: &str = "/v1/usage";
/// Developer Origin App earnings summary endpoint (`GET`).
pub const DEVELOPER_EARNINGS_PATH: &str = "/api/developer/earnings";
/// Developer LastDB Cloud billing credit application endpoint (`POST`).
pub const DEVELOPER_EARNINGS_CREDIT_PATH: &str = "/api/developer/earnings/credit";

/// Machine-readable error code returned on HTTP 403 when a paid subscription is required.
pub const PAID_ACCOUNT_REQUIRED_CODE: &str = "PAID_ACCOUNT_REQUIRED";
/// Subscription status value denoting an active paid plan.
pub const PAYMENT_ACTIVE_STATUS: &str = "active";
/// Bounded response byte limit enforced by clients on account/billing JSON responses (64 KiB).
pub const MAX_AUTH_JSON_BYTES: usize = 65_536;

/// Empty JSON object body (`{}`) sent to POST endpoints with no parameters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct EmptyRequest {}

/// Shared success body `{ "ok": true }` for routes that ack without other fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OkResponse {
    pub ok: bool,
}

/// Opaque Stripe thin-notification JSON for `POST /api/auth/payments/webhook`.
///
/// Handlers verify `Stripe-Signature` over the exact request bytes, then decode.
/// LastDB does not model Stripe's notification fields; unknown keys are kept.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(transparent)]
pub struct PaymentWebhookRequest(pub serde_json::Map<String, serde_json::Value>);

/// Request body for `POST /api/auth/payments/checkout`.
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

/// Request body for `POST /api/auth/cli/register`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CliRegisterRequest {
    /// 64 lowercase hex Ed25519 verifying key of the node identity.
    pub public_key: String,
    /// UTC Unix timestamp in seconds.
    pub timestamp: i64,
    /// Standard base64 64-byte Ed25519 signature over `"{public_key}:{timestamp}"`.
    pub signature: String,
    /// Random UUIDv4 identifying this device.
    pub device_id: String,
}

/// 2xx response body for `POST /api/auth/cli/register`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CliRegisterResponse {
    pub ok: bool,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub user_hash: Option<String>,
}

/// 2xx response body for `GET /api/auth/payments/status`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PaymentStatusResponse {
    pub ok: bool,
    pub user_hash: String,
    pub configured: bool,
    pub status: String,
    pub can_checkout: bool,
    pub can_manage: bool,
    pub review_required: bool,
}

/// 2xx response body for `POST /api/auth/payments/checkout` and `POST /api/auth/payments/portal`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PaymentHostedUrlResponse {
    pub ok: bool,
    pub url: String,
}

/// Request body for `POST /api/developer/validate-key`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperKeyValidateRequest {
    /// Developer API key (`ldc_<48 hex>`; older keys `em_<48 hex>`).
    pub api_key: String,
}

/// 2xx response body for `POST /api/developer/validate-key`.
///
/// `ok` is always true on HTTP 200. `valid` is whether the key may publish.
/// When `valid` is true, `user_hash` is set and optional `delegate_key` /
/// `app_id` bindings are echoed. When `valid` is false, `error` names the
/// refusal and the binding fields are absent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperKeyValidateResponse {
    pub ok: bool,
    pub valid: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
}

/// Request body for `POST /api/developer/api-keys`.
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

/// 2xx response body for `POST /api/developer/api-keys`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperKeyCreateResponse {
    pub ok: bool,
    /// Full newly minted developer API key (`ldc_<48 hex>`; older keys `em_<48 hex>`).
    pub key: String,
    /// Non-secret key prefix (`ldc_<10 hex>...`; older keys `em_<10 hex>...`).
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
#[serde(deny_unknown_fields)]
pub struct DeveloperKeyRow {
    pub prefix: String,
    pub created_at: i64,
    #[serde(default)]
    pub last_used_at: Option<i64>,
    pub is_active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegate_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
}

/// 2xx response body for `GET /api/developer/api-keys`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperKeyListResponse {
    pub ok: bool,
    pub keys: Vec<DeveloperKeyRow>,
}

/// Request body for `DELETE /api/developer/api-keys`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperKeyRevokeRequest {
    pub prefix: String,
}

/// 2xx response body for `DELETE /api/developer/api-keys`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperKeyRevokeResponse {
    pub ok: bool,
}

/// 2xx response body for `GET /api/developer/earnings`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperEarningsResponse {
    pub ok: bool,
    pub origin_referrals: u64,
    pub origin_invoices_credited: u64,
    pub total_earned_cents: u64,
    pub pending_cents: u64,
    pub cleared_cents: u64,
    pub credited_cents: u64,
    pub clawed_back_cents: u64,
    pub clearing_hold_days: u64,
}

/// Request body for `POST /api/developer/earnings/credit`.
///
/// `{}` applies all available cleared cents; setting `amount_cents` applies an exact amount.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperBillCreditRequest {
    /// Optional exact amount in USD cents (>= 100) to apply toward this account's LastDB Cloud bill.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amount_cents: Option<u64>,
}

/// 2xx response body for `POST /api/developer/earnings/credit`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperBillCreditResponse {
    pub ok: bool,
    pub credit_id: String,
    pub amount_cents: u64,
    pub remaining_cleared_cents: u64,
}

/// Shared non-2xx / refusal JSON error envelope returned by LastDB Cloud account and registry APIs.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CloudApiError {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ok: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<String>,
}

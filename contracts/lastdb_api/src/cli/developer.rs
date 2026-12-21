//! `lastdb` CLI `--json` outputs of the developer account commands: `app earnings`,
//! `cloud developer-key` and `app publish-key`.

use serde::{Deserialize, Serialize};

#[cfg(feature = "schema")]
use crate::types::Nullable;

/// `lastdb app earnings --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct EarningsJson {
    /// Null when the home has no saved account id.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub account_id: Option<String>,
    pub environment: String,
    pub origin_referrals: u64,
    pub origin_invoices_credited: u64,
    pub total_earned_cents: u64,
    pub pending_cents: u64,
    pub cleared_cents: u64,
    pub credited_cents: u64,
    pub clawed_back_cents: u64,
    /// How long an earning is pending before it clears, in milliseconds.
    pub clearing_hold_ms: u64,
    /// Cumulative cents paid out via Stripe Connect. Absent when the service omits it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub paid_out_cents: Option<u64>,
    /// Stripe Connect recipient readiness (`not_connected`, `pending`, `ready`, `restricted`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub payout_account_status: Option<String>,
    /// Minimum cash payout in USD cents. Absent when cash payouts are not offered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "u64"))]
    pub min_payout_cents: Option<u64>,
}

/// `lastdb app earnings credit --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct BillCreditJson {
    /// Null when the home has no saved account id.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub account_id: Option<String>,
    pub environment: String,
    pub credit_id: String,
    pub amount_cents: u64,
    pub remaining_cleared_cents: u64,
}

/// `lastdb app earnings payout-setup --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PayoutAccountJson {
    /// Null when the home has no saved account id.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub account_id: Option<String>,
    pub environment: String,
    /// Stripe Connect recipient readiness (`not_connected`, `pending`, `ready`, `restricted`).
    pub status: String,
    /// Stripe-hosted onboarding, remediation, or Express Dashboard URL.
    pub url: String,
    pub min_payout_cents: u64,
}

/// `lastdb app earnings payout --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PayoutJson {
    /// Null when the home has no saved account id.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub account_id: Option<String>,
    pub environment: String,
    pub payout_id: String,
    pub transfer_id: String,
    pub amount_cents: u64,
    pub remaining_cleared_cents: u64,
}

/// `lastdb cloud developer-key create --save --json`: the key is saved, not printed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DevKeySavedJson {
    pub saved: bool,
    pub key_file: String,
    pub prefix: String,
    /// When the key was created, in milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    pub environment: String,
}

/// `lastdb cloud developer-key create --json` without `--save`: the key itself is printed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DevKeyShownJson {
    pub saved: bool,
    pub key: String,
    pub prefix: String,
    /// When the key was created, in milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    pub environment: String,
}

/// `lastdb cloud developer-key list --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DevKeyListJson {
    pub environment: String,
    pub keys: Vec<DevKeyRowJson>,
}

/// One developer API key in [`DevKeyListJson`] and [`PublishKeyListJson`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DevKeyRowJson {
    pub prefix: String,
    /// When the key was created, in milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    /// When the key was last used, in milliseconds since the Unix epoch. Null when the key was
    /// never used.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<u64>"))]
    pub last_used_at_ms: Option<u64>,
    pub is_active: bool,
    /// The delegate key of a CI publish key; absent on an ordinary developer key.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub delegate_key: Option<String>,
    /// The one app the key may publish; absent when it may publish any app of the account.
    #[serde(default, deserialize_with = "crate::some")]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub app_id: Option<String>,
}

/// `lastdb cloud developer-key revoke --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct DevKeyRevokedJson {
    pub prefix: String,
    pub revoked: bool,
    pub removed_saved_key: bool,
    pub environment: String,
}

/// `lastdb app publish-key create --json`: the delegated CI publish key, printed once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PublishKeyCreatedJson {
    /// The one app the key may publish; null when it may publish any app of the account.
    #[cfg_attr(feature = "schema", schemars(with = "Nullable<String>"))]
    pub app_id: Option<String>,
    /// When the key was created, in milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    pub delegate_key: String,
    pub environment: String,
    pub prefix: String,
    pub publish_key: String,
    pub publisher_key: String,
}

/// `lastdb app publish-key list --json`: the developer keys bound to a delegated CI key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PublishKeyListJson {
    pub environment: String,
    pub keys: Vec<DevKeyRowJson>,
}

/// `lastdb app publish-key revoke --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(not(feature = "exhaustive"), non_exhaustive)]
pub struct PublishKeyRevokedJson {
    pub environment: String,
    pub prefix: String,
    pub removed_saved_key: bool,
    pub revoked: bool,
}

/// Register this module's output types in the owner OpenAPI document.
#[cfg(feature = "schema")]
pub(crate) fn register_schemas(generator: &mut schemars::SchemaGenerator) {
    let _ = generator.subschema_for::<EarningsJson>();
    let _ = generator.subschema_for::<BillCreditJson>();
    let _ = generator.subschema_for::<PayoutAccountJson>();
    let _ = generator.subschema_for::<PayoutJson>();
    let _ = generator.subschema_for::<DevKeySavedJson>();
    let _ = generator.subschema_for::<DevKeyShownJson>();
    let _ = generator.subschema_for::<DevKeyListJson>();
    let _ = generator.subschema_for::<DevKeyRevokedJson>();
    let _ = generator.subschema_for::<PublishKeyCreatedJson>();
    let _ = generator.subschema_for::<PublishKeyListJson>();
    let _ = generator.subschema_for::<PublishKeyRevokedJson>();
}

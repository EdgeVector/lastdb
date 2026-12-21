//! Developer Origin App earnings, bill credits, and Stripe Connect cash payouts.

#[cfg(feature = "schema")]
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Minimum cleared cents for a LastDB Cloud bill credit (`lastdb app earnings credit`).
pub const MIN_BILL_CREDIT_CENTS: u64 = 100;
/// Minimum cleared cents for a Stripe Connect cash payout (`lastdb app earnings payout`).
pub const MIN_PAYOUT_CENTS: u64 = 5_000;

/// Stripe Connect recipient account readiness for cash payouts.
///
/// The list grows: a client reads a value it does not know as [`PayoutAccountStatus::Unknown`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayoutAccountStatus {
    /// No Stripe Connect recipient account has been created yet.
    NotConnected,
    /// Onboarding or remediation is incomplete; continue at the hosted URL.
    Pending,
    /// The recipient account can receive US cash payouts.
    Ready,
    /// Stripe restricted the account; open the hosted URL to remediate.
    Restricted,
    /// A value this build does not know. A service may send `unknown` for a state it cannot name.
    #[serde(other)]
    Unknown,
}

impl PayoutAccountStatus {
    /// Every value, in declaration order.
    pub const ALL: &'static [Self] = &[
        Self::NotConnected,
        Self::Pending,
        Self::Ready,
        Self::Restricted,
        Self::Unknown,
    ];

    /// The wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotConnected => "not_connected",
            Self::Pending => "pending",
            Self::Ready => "ready",
            Self::Restricted => "restricted",
            Self::Unknown => "unknown",
        }
    }

    /// The value of a wire spelling; [`PayoutAccountStatus::Unknown`] for one this build does not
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

impl std::fmt::Display for PayoutAccountStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(feature = "schema")]
impl JsonSchema for PayoutAccountStatus {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "PayoutAccountStatus".into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let names: Vec<&str> = Self::ALL.iter().map(|status| status.as_str()).collect();
        schemars::json_schema!({
            "type": "string",
            "enum": names,
            "x-lastdb-open": true,
            "description": "Stripe Connect recipient readiness. not_connected: no account yet. pending: finish onboarding or remediation at the hosted URL. ready: can receive US cash payouts. restricted: Stripe blocked payouts; open the hosted URL. unknown: a state the service cannot name. The list grows: a client reads a value it does not know as unknown."
        })
    }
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
    /// Cumulative cents paid out via Stripe Connect cash payouts. Zero when the service omits it.
    #[serde(default)]
    pub paid_out_cents: u64,
    /// Stripe Connect recipient readiness, when the service reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payout_account_status: Option<PayoutAccountStatus>,
    /// Minimum cash payout in USD cents ([`MIN_PAYOUT_CENTS`] today). Absent when cash payouts are not offered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_payout_cents: Option<u64>,
}

/// Request body for `POST /v5/developer/earnings/credit`.
///
/// `{}` applies all available cleared cents; setting `amount_cents` applies an exact amount.
/// Send an [`super::IDEMPOTENCY_KEY_HEADER`] so a retry does not apply a second credit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperBillCreditRequest {
    /// Optional exact amount in USD cents (>= [`MIN_BILL_CREDIT_CENTS`]) to apply toward this account's LastDB Cloud bill.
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

/// 2xx response body for `POST /v5/developer/earnings/payout-account`.
///
/// `url` is a Stripe-hosted Account Link (onboarding or remediation) when the account is not
/// ready, or an Express Dashboard login link once [`PayoutAccountStatus::Ready`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct DeveloperPayoutAccountResponse {
    /// Connected account readiness for US cash payouts.
    pub status: PayoutAccountStatus,
    /// Stripe-hosted onboarding, remediation, or Express Dashboard URL.
    pub url: String,
    /// Minimum cash payout in USD cents ([`MIN_PAYOUT_CENTS`] today).
    pub min_payout_cents: u64,
}

/// Request body for `POST /v5/developer/earnings/payout`.
///
/// `{}` pays out all available cleared cents; setting `amount_cents` pays an exact amount.
/// The service refuses below [`MIN_PAYOUT_CENTS`] and requires a ready US recipient account.
/// Send an [`super::IDEMPOTENCY_KEY_HEADER`] so a retry does not start a second payout.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeveloperPayoutRequest {
    /// Optional exact amount in USD cents (>= [`MIN_PAYOUT_CENTS`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amount_cents: Option<u64>,
}

/// 2xx response body for `POST /v5/developer/earnings/payout`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(JsonSchema))]
#[cfg_attr(feature = "schema", schemars(extend("x-lastdb-open" = true)))]
pub struct DeveloperPayoutResponse {
    /// LastDB Cloud payout receipt id.
    pub payout_id: String,
    /// Stripe Connect transfer id for the cash movement.
    pub transfer_id: String,
    pub amount_cents: u64,
    pub remaining_cleared_cents: u64,
}

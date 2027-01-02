//! Additive multi-plan storage formatting, status display, and second-purchase confirmation.

use lastdb_cloud_api::auth::{PaymentStatusResponse, SubscriptionStatus, NONPAYMENT_RETENTION_MS};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

const BINARY_TIB_BYTES: u64 = 1_099_511_627_776;
const BINARY_GIB_BYTES: u64 = 1_073_741_824;
const BINARY_100_MIB_BYTES: u64 = 104_857_600;
const BINARY_MIB_BYTES: u64 = 1_048_576;

const DISPLAY_TB: u64 = 1_000_000_000_000;
const DISPLAY_GB: u64 = 1_000_000_000;
const DISPLAY_100_MB: u64 = 100_000_000;
const DISPLAY_MB: u64 = 1_000_000;
const DISPLAY_KB: u64 = 1_000;

#[derive(Clone, Debug, Default)]
pub(crate) struct PlanSummary {
    plan_id: String,
    source: String,
    storage_bytes: u64,
    status: String,
    current_period_end_ms: Option<u64>,
    ended_at_ms: Option<u64>,
    renews: Option<bool>,
    discount_ends_at_ms: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct AdditivePaymentStatus {
    pub(crate) storage_quota_bytes: Option<u64>,
    pub(crate) storage_used_bytes: Option<u64>,
    pub(crate) all_plans_ended_at_ms: Option<u64>,
    pub(crate) trial_kind: Option<String>,
    pub(crate) grant_source: Option<String>,
    pub(crate) has_plans_field: bool,
    pub(crate) plans: Vec<PlanSummary>,
}

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct RawPlanEntry {
    plan_id: Option<String>,
    source: Option<String>,
    storage_bytes: Option<u64>,
    status: Option<String>,
    current_period_end_ms: Option<u64>,
    ended_at_ms: Option<u64>,
    renews: Option<bool>,
    discount_ends_at_ms: Option<u64>,
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum RawPlansCollection {
    Map(BTreeMap<String, RawPlanEntry>),
    List(Vec<RawPlanEntry>),
}

#[derive(serde::Deserialize, Default)]
#[serde(default)]
struct RawAdditiveStatus {
    storage_quota_bytes: Option<u64>,
    storage_used_bytes: Option<u64>,
    all_plans_ended_at_ms: Option<u64>,
    trial_kind: Option<String>,
    grant_source: Option<String>,
    plans: Option<RawPlansCollection>,
}

fn clean_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
        .map(str::to_owned)
}

impl RawPlanEntry {
    fn to_summary(&self, fallback_id: Option<&str>) -> Option<PlanSummary> {
        let plan_id = clean_opt(self.plan_id.as_deref()).or_else(|| clean_opt(fallback_id))?;
        Some(PlanSummary {
            plan_id,
            source: clean_opt(self.source.as_deref()).unwrap_or_default(),
            storage_bytes: self.storage_bytes.unwrap_or(0),
            status: clean_opt(self.status.as_deref()).unwrap_or_else(|| "unknown".to_owned()),
            current_period_end_ms: self.current_period_end_ms,
            ended_at_ms: self.ended_at_ms,
            renews: self.renews,
            discount_ends_at_ms: self.discount_ends_at_ms,
        })
    }
}

impl AdditivePaymentStatus {
    pub(crate) fn from_status_bytes(bytes: &[u8]) -> Self {
        let Ok(raw) = serde_json::from_slice::<RawAdditiveStatus>(bytes) else {
            return Self::default();
        };
        let (has_plans_field, mut plans) = match raw.plans {
            Some(RawPlansCollection::Map(entries)) => (
                true,
                entries
                    .iter()
                    .filter_map(|(k, v)| v.to_summary(Some(k)))
                    .collect(),
            ),
            Some(RawPlansCollection::List(items)) => (
                true,
                items.iter().filter_map(|v| v.to_summary(None)).collect(),
            ),
            None => (false, Vec::new()),
        };
        let now_ms = now_unix_ms();
        plans.sort_by(|a, b| {
            plan_is_active(b, now_ms)
                .cmp(&plan_is_active(a, now_ms))
                .then_with(|| a.plan_id.cmp(&b.plan_id))
        });
        Self {
            storage_quota_bytes: raw.storage_quota_bytes,
            storage_used_bytes: raw.storage_used_bytes,
            all_plans_ended_at_ms: raw.all_plans_ended_at_ms,
            trial_kind: clean_opt(raw.trial_kind.as_deref()),
            grant_source: clean_opt(raw.grant_source.as_deref()),
            has_plans_field,
            plans,
        }
    }
}

/// Normalize binary plan byte constants (`1 TiB` -> `1 TB`, `1 GiB` -> `1 GB`, `100 MiB` -> `100 MB`)
/// and mixed sums into decimal display units so additive totals render clean labels.
#[must_use]
pub(crate) fn normalize_to_display_units(raw_bytes: u64) -> u64 {
    if raw_bytes == 0 {
        return 0;
    }
    for tib in 0..=8_u64 {
        let Some(after_tib) = raw_bytes.checked_sub(tib * BINARY_TIB_BYTES) else {
            break;
        };
        for gib in 0..=8_u64 {
            let Some(after_gib) = after_tib.checked_sub(gib * BINARY_GIB_BYTES) else {
                break;
            };
            for mib100 in 0..=8_u64 {
                let Some(rem) = after_gib.checked_sub(mib100 * BINARY_100_MIB_BYTES) else {
                    break;
                };
                if rem.is_multiple_of(DISPLAY_100_MB) {
                    return tib
                        .saturating_mul(DISPLAY_TB)
                        .saturating_add(gib.saturating_mul(DISPLAY_GB))
                        .saturating_add(mib100.saturating_mul(DISPLAY_100_MB))
                        .saturating_add(rem);
                }
            }
        }
    }
    if raw_bytes.is_multiple_of(BINARY_TIB_BYTES) {
        (raw_bytes / BINARY_TIB_BYTES).saturating_mul(DISPLAY_TB)
    } else if raw_bytes.is_multiple_of(BINARY_GIB_BYTES) {
        (raw_bytes / BINARY_GIB_BYTES).saturating_mul(DISPLAY_GB)
    } else if raw_bytes.is_multiple_of(BINARY_MIB_BYTES) {
        (raw_bytes / BINARY_MIB_BYTES).saturating_mul(DISPLAY_MB)
    } else {
        raw_bytes
    }
}

fn format_scaled(units: u64, scale: u64, decimals: u32, suffix: &str) -> String {
    let factor = 10_u64.pow(decimals);
    let scaled =
        (u128::from(units) * u128::from(factor) + u128::from(scale / 2)) / u128::from(scale);
    let (whole, frac) = (scaled / u128::from(factor), scaled % u128::from(factor));
    if frac == 0 || decimals == 0 {
        return format!("{whole} {suffix}");
    }
    let width = decimals as usize;
    let frac_text = format!("{frac:0width$}");
    format!("{whole}.{} {suffix}", frac_text.trim_end_matches('0'))
}

#[must_use]
pub(crate) fn format_display_units(units: u64) -> String {
    if units == 0 {
        "0 GB".to_owned()
    } else if units >= DISPLAY_TB {
        format_scaled(units, DISPLAY_TB, 3, "TB")
    } else if units >= DISPLAY_GB {
        format_scaled(units, DISPLAY_GB, 1, "GB")
    } else if units >= DISPLAY_MB {
        format_scaled(units, DISPLAY_MB, 1, "MB")
    } else if units >= DISPLAY_KB {
        format_scaled(units, DISPLAY_KB, 1, "KB")
    } else {
        format!("{units} B")
    }
}

#[must_use]
pub(crate) fn format_storage_bytes(raw_bytes: u64) -> String {
    format_display_units(normalize_to_display_units(raw_bytes))
}

/// Express raw used bytes on the same normalized display-unit basis as the allowance so
/// binary-sized plans never render usage higher than the quota while below the raw byte limit.
fn scale_used_to_display_units(used_raw: u64, quota_raw: u64, quota_units: u64) -> u64 {
    if quota_raw == 0 || quota_units == 0 || quota_raw == quota_units {
        return used_raw;
    }
    let scaled = (u128::from(used_raw) * u128::from(quota_units)) / u128::from(quota_raw);
    u64::try_from(scaled).unwrap_or(u64::MAX)
}

fn format_used_units(units: u64) -> String {
    if units == 0 {
        "0 B".to_owned()
    } else if units >= DISPLAY_TB - DISPLAY_GB / 20 {
        format_scaled(units, DISPLAY_TB, 1, "TB")
    } else if units >= DISPLAY_GB - DISPLAY_MB / 20 {
        format_scaled(units, DISPLAY_GB, 1, "GB")
    } else if units >= DISPLAY_MB - DISPLAY_KB / 20 {
        format_scaled(units, DISPLAY_MB, 1, "MB")
    } else if units >= DISPLAY_KB {
        format_scaled(units, DISPLAY_KB, 1, "KB")
    } else {
        format!("{units} B")
    }
}

pub(crate) fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn plan_is_active(plan: &PlanSummary, now_ms: u64) -> bool {
    matches!(plan.status.as_str(), "active" | "trialing")
        && plan.ended_at_ms.is_none_or(|ended| ended > now_ms)
}

pub(crate) fn active_plan_sums(plans: &[PlanSummary], now_ms: u64) -> (usize, u64, u64) {
    plans.iter().filter(|p| plan_is_active(p, now_ms)).fold(
        (0, 0_u64, 0_u64),
        |(c, raw, units), p| {
            (
                c + 1,
                raw.saturating_add(p.storage_bytes),
                units.saturating_add(normalize_to_display_units(p.storage_bytes)),
            )
        },
    )
}

fn plan_source_label(plan: &PlanSummary) -> &str {
    match plan.source.as_str() {
        "stripe_web" | "stripe_legacy_1tb" => "Web / Stripe",
        "developer_alpha" => "Developer Alpha",
        "apple_ios" => "iPhone / App Store",
        "steam_partipull" => "Parti Pull on Steam",
        "partipull_trial" => "Parti Pull trial",
        "free_program" => "Free offer",
        other if !other.is_empty() => other,
        _ if plan.plan_id.starts_with("stripe:") || plan.plan_id == "legacy:1tb" => "Web / Stripe",
        _ if plan.plan_id.starts_with("apple:") => "iPhone / App Store",
        _ if plan.plan_id.starts_with("steam:") => "Parti Pull on Steam",
        _ if plan.plan_id.starts_with("program:") => "Free offer",
        _ => "Cloud plan",
    }
}

fn fmt_utc(ms: u64, pat: &str) -> Option<String> {
    i64::try_from(ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|dt| dt.format(pat).to_string())
}

fn format_plan_line(plan: &PlanSummary, now_ms: u64) -> String {
    let (label, size, active) = (
        plan_source_label(plan),
        format_storage_bytes(plan.storage_bytes),
        plan_is_active(plan, now_ms),
    );
    let date_note = if active {
        plan.current_period_end_ms
            .filter(|&ms| ms > 0)
            .and_then(|ms| fmt_utc(ms, "%Y-%m-%d"))
            .map_or_else(String::new, |date| {
                let verb = if plan.renews == Some(true) {
                    "renews"
                } else {
                    "ends"
                };
                format!(", {verb} {date}")
            })
    } else {
        plan.ended_at_ms
            .or(plan.current_period_end_ms)
            .filter(|&ms| ms > 0)
            .and_then(|ms| fmt_utc(ms, "%Y-%m-%d"))
            .map_or_else(String::new, |date| format!(", ended {date}"))
    };
    let discount_note = active
        .then_some(plan.discount_ends_at_ms)
        .flatten()
        .filter(|&ms| ms > now_ms)
        .and_then(|ms| fmt_utc(ms, "%Y-%m-%d"))
        .map_or_else(String::new, |date| format!(", free until {date}"));
    format!(
        "  - {label}: {size} ({}{date_note}{discount_note})",
        plan.status
    )
}

pub(crate) fn print_status_details(
    parsed: &PaymentStatusResponse,
    additive: &AdditivePaymentStatus,
) {
    let now_ms = now_unix_ms();
    let (active_count, active_raw, active_units) = active_plan_sums(&additive.plans, now_ms);
    let has_plans = !additive.plans.is_empty();
    let allowance_basis = if let Some(quota) = additive.storage_quota_bytes {
        let units = if has_plans && quota == active_raw {
            active_units
        } else {
            normalize_to_display_units(quota)
        };
        Some((quota, units))
    } else {
        additive
            .has_plans_field
            .then_some((active_raw, active_units))
    };
    if let Some((quota_raw, quota_units)) = allowance_basis {
        let total = format_display_units(quota_units);
        if let Some(used_raw) = additive.storage_used_bytes {
            let used_units = scale_used_to_display_units(used_raw, quota_raw, quota_units);
            println!(
                "Storage:         {} / {total}",
                format_used_units(used_units)
            );
        } else {
            println!("Storage:         {total}");
        }
    }
    if has_plans {
        if active_count == additive.plans.len() {
            println!("Plans:           {active_count} active");
        } else {
            println!(
                "Plans:           {active_count} active ({} total)",
                additive.plans.len()
            );
        }
        for plan in &additive.plans {
            println!("{}", format_plan_line(plan, now_ms));
        }
    }
    let zero_active = if additive.has_plans_field {
        active_count == 0
    } else {
        !matches!(
            parsed.status,
            SubscriptionStatus::Active | SubscriptionStatus::Trialing
        )
    };
    let deadline = (parsed.billing_after_ms > 0)
        .then_some(parsed.billing_after_ms)
        .or_else(|| {
            additive
                .all_plans_ended_at_ms
                .filter(|&ms| ms > 0)
                .map(|ms| ms.saturating_add(NONPAYMENT_RETENTION_MS))
        });
    if zero_active {
        if let Some(when) = deadline.and_then(|ms| fmt_utc(ms, "%Y-%m-%d %H:%M UTC")) {
            println!(
                "Cloud retention: 30-day window until {when}; cloud copies may be deleted after this date unless a plan is active. Local data on this device is never deleted."
            );
        }
    }
}

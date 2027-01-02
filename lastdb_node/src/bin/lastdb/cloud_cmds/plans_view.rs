//! Additive multi-plan storage formatting, status display, and second-purchase confirmation.

use lastdb_cloud_api::auth::{PaymentStatusResponse, SubscriptionStatus, NONPAYMENT_RETENTION_MS};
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
pub(super) struct PlanSummary {
    pub(super) plan_id: String,
    pub(super) source: String,
    pub(super) storage_bytes: u64,
    pub(super) status: String,
    pub(super) current_period_end_ms: Option<u64>,
    pub(super) ended_at_ms: Option<u64>,
    pub(super) renews: Option<bool>,
    pub(super) discount_ends_at_ms: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct AdditivePaymentStatus {
    pub(super) storage_quota_bytes: Option<u64>,
    pub(super) storage_used_bytes: Option<u64>,
    pub(super) all_plans_ended_at_ms: Option<u64>,
    pub(super) trial_kind: Option<String>,
    pub(super) grant_source: Option<String>,
    pub(super) has_plans_field: bool,
    pub(super) plans: Vec<PlanSummary>,
}

fn val_u64(map: &serde_json::Map<String, serde_json::Value>, key: &str) -> Option<u64> {
    map.get(key).and_then(serde_json::Value::as_u64)
}

fn clean_opt(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
        .map(str::to_owned)
}

fn val_str(map: &serde_json::Map<String, serde_json::Value>, key: &str) -> Option<String> {
    clean_opt(map.get(key).and_then(serde_json::Value::as_str))
}

fn parse_plan_entry(fallback_id: Option<&str>, raw: &serde_json::Value) -> Option<PlanSummary> {
    let obj = raw.as_object()?;
    let plan_id = val_str(obj, "plan_id").or_else(|| clean_opt(fallback_id))?;
    Some(PlanSummary {
        plan_id,
        source: val_str(obj, "source").unwrap_or_default(),
        storage_bytes: val_u64(obj, "storage_bytes").unwrap_or(0),
        status: val_str(obj, "status").unwrap_or_else(|| "unknown".to_owned()),
        current_period_end_ms: val_u64(obj, "current_period_end_ms"),
        ended_at_ms: val_u64(obj, "ended_at_ms"),
        renews: obj.get("renews").and_then(serde_json::Value::as_bool),
        discount_ends_at_ms: val_u64(obj, "discount_ends_at_ms"),
    })
}

impl AdditivePaymentStatus {
    pub(super) fn from_status_bytes(bytes: &[u8]) -> Self {
        let Ok(serde_json::Value::Object(map)) = serde_json::from_slice(bytes) else {
            return Self::default();
        };
        let mut has_plans_field = false;
        let mut plans = Vec::new();
        match map.get("plans") {
            Some(serde_json::Value::Object(entries)) => {
                has_plans_field = true;
                plans.extend(
                    entries
                        .iter()
                        .filter_map(|(k, v)| parse_plan_entry(Some(k), v)),
                );
            }
            Some(serde_json::Value::Array(items)) => {
                has_plans_field = true;
                plans.extend(items.iter().filter_map(|v| parse_plan_entry(None, v)));
            }
            _ => {}
        }
        let now_ms = now_unix_ms();
        plans.sort_by(|a, b| {
            plan_is_active(b, now_ms)
                .cmp(&plan_is_active(a, now_ms))
                .then_with(|| a.plan_id.cmp(&b.plan_id))
        });
        Self {
            storage_quota_bytes: val_u64(&map, "storage_quota_bytes"),
            storage_used_bytes: val_u64(&map, "storage_used_bytes"),
            all_plans_ended_at_ms: val_u64(&map, "all_plans_ended_at_ms"),
            trial_kind: val_str(&map, "trial_kind"),
            grant_source: val_str(&map, "grant_source"),
            has_plans_field,
            plans,
        }
    }
}

/// Normalize binary plan byte constants (`1 TiB` -> `1 TB`, `1 GiB` -> `1 GB`, `100 MiB` -> `100 MB`)
/// and mixed sums into decimal display units so additive totals render clean labels.
#[must_use]
pub(super) fn normalize_to_display_units(raw_bytes: u64) -> u64 {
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
                if rem % DISPLAY_100_MB == 0 {
                    return tib
                        .saturating_mul(DISPLAY_TB)
                        .saturating_add(gib.saturating_mul(DISPLAY_GB))
                        .saturating_add(mib100.saturating_mul(DISPLAY_100_MB))
                        .saturating_add(rem);
                }
            }
        }
    }
    if raw_bytes % BINARY_TIB_BYTES == 0 {
        (raw_bytes / BINARY_TIB_BYTES).saturating_mul(DISPLAY_TB)
    } else if raw_bytes % BINARY_GIB_BYTES == 0 {
        (raw_bytes / BINARY_GIB_BYTES).saturating_mul(DISPLAY_GB)
    } else if raw_bytes % BINARY_MIB_BYTES == 0 {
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
pub(super) fn format_display_units(units: u64) -> String {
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
pub(super) fn format_storage_bytes(raw_bytes: u64) -> String {
    format_display_units(normalize_to_display_units(raw_bytes))
}

fn format_used_bytes(used: u64) -> String {
    if used == 0 {
        "0 B".to_owned()
    } else if used >= DISPLAY_TB {
        format_scaled(used, DISPLAY_TB, 1, "TB")
    } else if used >= DISPLAY_GB {
        format_scaled(used, DISPLAY_GB, 1, "GB")
    } else if used >= DISPLAY_MB {
        format_scaled(used, DISPLAY_MB, 1, "MB")
    } else if used >= DISPLAY_KB {
        format_scaled(used, DISPLAY_KB, 1, "KB")
    } else {
        format!("{used} B")
    }
}

pub(super) fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn plan_is_active(plan: &PlanSummary, now_ms: u64) -> bool {
    matches!(plan.status.as_str(), "active" | "trialing")
        && plan.ended_at_ms.is_none_or(|ended| ended > now_ms)
}

pub(super) fn active_plan_sums(plans: &[PlanSummary], now_ms: u64) -> (usize, u64, u64) {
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

pub(super) fn print_status_details(
    parsed: &PaymentStatusResponse,
    additive: &AdditivePaymentStatus,
) {
    let now_ms = now_unix_ms();
    let (active_count, active_raw, active_units) = active_plan_sums(&additive.plans, now_ms);
    let allowance = if let Some(quota) = additive.storage_quota_bytes {
        Some(if !additive.plans.is_empty() && quota == active_raw {
            format_display_units(active_units)
        } else {
            format_storage_bytes(quota)
        })
    } else {
        additive
            .has_plans_field
            .then(|| format_display_units(active_units))
    };
    if let Some(total) = allowance {
        if let Some(used) = additive.storage_used_bytes {
            println!("Storage:         {} / {total}", format_used_bytes(used));
        } else {
            println!("Storage:         {total}");
        }
    }
    if !additive.plans.is_empty() {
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

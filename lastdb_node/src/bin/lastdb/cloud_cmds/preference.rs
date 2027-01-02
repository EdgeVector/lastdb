//! Local background sync preference, independent of account and subscription.
use super::{account, print_pretty_json, setup, CloudPaymentCommand};
use lastdb_api::cli::cloud::{CloudPaymentStatusJson, CloudPaymentUrlJson};
use lastdb_cloud_api::auth::{PaymentStatusResponse, SubscriptionStatus};
use lastdb_node::cloud;
use std::io::{BufRead, BufReader, IsTerminal, Read, Write};
use std::path::Path;

pub(super) fn change(
    home: &Path,
    explicit: bool,
    enabled: bool,
    manage_subscription: bool,
) -> Result<(), String> {
    if enabled && manage_subscription {
        return Err(
            "Use 'lastdb cloud sync off --manage-subscription' to stop sync and manage billing."
                .into(),
        );
    }
    let home = super::enrollment_home::resolve_existing_home_path(home)?;
    lastdb_node::offline_home::Directory::open(&home).map_err(|e| e.to_string())?;
    let changed = cloud::sync_enabled(&home) != enabled;
    cloud::set_sync_enabled(&home, enabled)?;
    lastdb_node::log_sync::request_wake(&home);
    setup::poke_running_daemon(explicit, &home);
    if enabled {
        println!("Cloud sync enabled for this home. Run 'lastdb status' to check the connection.");
    } else {
        println!("Cloud sync off for this home. Local data stays here.");
        if changed {
            println!("New changes will not be backed up. Billing continues independently. Cloud copies remain subject to existing deletion requests and the 30-day nonpayment policy.");
            println!("Use 'lastdb cloud payment portal' to manage or cancel billing.");
        }
        if manage_subscription {
            println!("Complete cancellation in the billing portal.");
            account::run_payment(
                &home,
                explicit,
                &account::load_cloud_session(&home)?,
                &CloudPaymentCommand::Portal { json: false },
            )?;
        }
    }
    Ok(())
}

fn utc(ms: u64) -> Option<chrono::DateTime<chrono::Utc>> {
    i64::try_from(ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
}

pub(crate) fn deletion_warning(deadline: Option<u64>) -> String {
    deadline.and_then(utc).map_or_else(String::new, |when| {
        format!(
            " Cloud copies are eligible for permanent deletion from {} if payment remains overdue.",
            when.format("%Y-%m-%d %H:%M UTC")
        )
    })
}

pub(crate) fn free_deletion_warning(deadline: Option<u64>) -> String {
    deadline.and_then(utc).map_or_else(String::new, |when| {
        format!(
            " Cloud copies are eligible for permanent deletion from {} unless you subscribe.",
            when.format("%Y-%m-%d %H:%M UTC")
        )
    })
}

fn free_date(until_ms: u64) -> Option<String> {
    utc(until_ms).map(|when| when.format("%Y-%m-%d").to_string())
}

/// The `lastdb status` line, while the end of the free months is still ahead.
pub(crate) fn free_months_line(until_ms: Option<u64>) -> Option<String> {
    let until =
        until_ms.filter(|&ms| cloud::free_months_end_within(ms, std::time::Duration::MAX))?;
    free_date(until).map(|date| {
        format!("Free months end: {date}. To keep syncing after that, keep a card on file: 'lastdb cloud payment portal'.")
    })
}

/// The one-line reminder of interactive commands shortly before the free months end.
pub(crate) fn free_reminder(until_ms: u64) -> String {
    let date = free_date(until_ms).map_or_else(|| "soon".to_owned(), |date| format!("on {date}"));
    format!("Reminder: free LastDB Cloud months end {date}. To keep syncing after that, keep a card on file: 'lastdb cloud payment portal'.")
}

pub(super) fn report(
    home: &Path,
    explicit: bool,
    account: &account::AuthenticatedAccount,
    environment: &str,
    json: bool,
) {
    let parsed = &account.parsed;
    let status = parsed.status.as_str().to_owned();
    let failed = parsed.payment_failed || setup::failed_payment(Some(&status));
    let enabled = cloud::sync_enabled(home);
    if enabled && parsed.configured {
        lastdb_node::log_sync::request_wake(home);
        setup::poke_running_daemon(explicit, home);
    }
    let report = CloudPaymentStatusJson {
        account_id: account.account_id.clone(),
        environment: environment.to_owned(),
        configured: parsed.configured,
        status,
        can_checkout: parsed.can_checkout,
        can_manage: parsed.can_manage,
        review_required: parsed.review_required,
        billing_after_ms: parsed.billing_after_ms,
        payment_failed: failed,
        payment_help_url: (enabled && failed)
            .then(|| cloud::billing_page(Some(environment)).to_owned()),
    };
    let deadline = (report.billing_after_ms > 0).then_some(report.billing_after_ms);
    // Ended free months: a deletion date, no failed payment and no running subscription.
    // An unfinished Checkout leaves the status pending while the deletion date still applies.
    let free_ended = enabled
        && !failed
        && deadline.is_some()
        && parsed.status != lastdb_cloud_api::auth::SubscriptionStatus::Active;
    if free_ended {
        crate::payment_warning::Warning::FreeEnded { after_ms: deadline }.print();
    }
    if enabled && failed {
        crate::payment_warning::Warning::PaymentFailed {
            page: cloud::billing_page(Some(environment)),
            after_ms: deadline,
        }
        .print();
    }
    if json {
        print_pretty_json(&report);
        return;
    }
    println!("Account:         {}", report.account_id);
    println!("Environment:     {}", report.environment);
    println!("Configured:      {}", report.configured);
    println!("Status:          {}", report.status);
    account::plans_view::print_status_details(parsed, &account.additive);
    if enabled && failed && !crate::payment_warning::shown_on_terminal() {
        println!(
            "{}{} Turn off with 'lastdb cloud sync off'.",
            cloud::PAYMENT_FAILED_MESSAGE,
            deletion_warning(deadline)
        );
    }
    if free_ended && !crate::payment_warning::shown_on_terminal() {
        println!(
            "Free months ended. Cloud uploads and downloads are paused.{} Run 'lastdb cloud payment checkout' to restore sync.",
            free_deletion_warning(deadline)
        );
    }
    let in_free_period = matches!(
        parsed.status,
        lastdb_cloud_api::auth::SubscriptionStatus::Active
            | lastdb_cloud_api::auth::SubscriptionStatus::Trialing
    ) && !failed
        && parsed.free_until_ms > 0;
    if let Some(date) = in_free_period
        .then_some(parsed.free_until_ms)
        .and_then(free_date)
    {
        println!("Free months end: {date}");
    }
    println!("Can checkout:    {}", report.can_checkout);
    println!("Can manage:      {}", report.can_manage);
    println!("Review required: {}", report.review_required);
}

pub(super) fn resolve_checkout_origin_app(
    home: &Path,
    explicit: Option<&str>,
    no_origin_app: bool,
) -> Result<Option<String>, String> {
    if no_origin_app {
        return Ok(None);
    }
    if let Some(raw) = explicit {
        let id = raw.trim().to_ascii_lowercase();
        if !crate::app_registry_index::valid_app_id(&id) {
            return Err(format!(
                "invalid --origin-app '{raw}': expected lowercase [a-z0-9-]{{1,40}}"
            ));
        }
        let root = crate::app_registry_index::managed::app_root(&id)?;
        let receipt = crate::app_registry_index::managed::receipt(&root.join("current"))
            .map_err(|_| format!("origin app '{id}' is not installed on this home"))?;
        if !crate::origin_app::is_public_registry_receipt(&receipt) {
            return Err(format!(
                "origin app '{id}' was installed from a non-public registry source and is not eligible"
            ));
        }
        if crate::origin_app::is_first_party_registry_receipt(&receipt) {
            return Err(format!(
                "'{id}' is a first-party app and cannot be set as --origin-app"
            ));
        }
        if !crate::origin_app::is_eligible_origin_receipt(&receipt) {
            return Err(format!(
                "origin app '{id}' does not carry an eligible public GitHub source"
            ));
        }
        return Ok(Some(id));
    }
    Ok(crate::origin_app::load_recorded(home))
}

pub(super) fn prepare_checkout_confirmation(
    parsed: &PaymentStatusResponse,
    additive: &account::plans_view::AdditivePaymentStatus,
) -> Result<Option<bool>, String> {
    use account::plans_view::{
        active_plan_sums, format_display_units, format_storage_bytes, now_unix_ms,
    };
    let (active_count, active_raw, active_units) = active_plan_sums(&additive.plans, now_unix_ms());
    let is_legacy_partipull_trial = !additive.has_plans_field
        && (additive.trial_kind.as_deref() == Some("partipull")
            || additive.grant_source.as_deref() == Some("partipull"));
    let legacy_active = !additive.has_plans_field
        && !is_legacy_partipull_trial
        && !parsed.payment_failed
        && parsed.status == SubscriptionStatus::Active;
    if active_count == 0 && !legacy_active {
        return Ok(None);
    }
    let current = if active_units > 0
        && additive
            .storage_quota_bytes
            .is_none_or(|quota| quota == active_raw)
    {
        format_display_units(active_units)
    } else if let Some(quota) = additive.storage_quota_bytes.filter(|&q| q > 0) {
        format_storage_bytes(quota)
    } else {
        "100 GB".to_owned()
    };
    eprintln!("You already have {current}. This adds another 100 GB for $10 a month.");
    confirm_additional_plan_prompt()?;
    Ok(Some(true))
}

fn confirm_additional_plan_prompt() -> Result<(), String> {
    if std::env::var("LASTDB_CONFIRM_ADDITIONAL_PLAN")
        .ok()
        .as_deref()
        == Some("1")
    {
        return Ok(());
    }
    if !std::io::stdin().is_terminal() || !std::io::stderr().is_terminal() {
        return Err(
            "Account already has an active plan. Re-run interactively in a terminal or set LASTDB_CONFIRM_ADDITIONAL_PLAN=1 to add another 100 GB plan for $10/month."
                .into(),
        );
    }
    eprint!("Continue to Stripe Checkout to add 100 GB for $10/month? [y/N]: ");
    let _ = std::io::stderr().flush();
    let mut line = String::new();
    BufReader::new(std::io::stdin().lock().take(64))
        .read_line(&mut line)
        .map_err(|_| "cannot read checkout confirmation from terminal")?;
    if matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
        Ok(())
    } else {
        Err("Checkout canceled.".into())
    }
}

/// Emit the unified `/billing` handoff URL in either human-readable or `--json` mode.
/// Returns `Ok(false)` when an older server returns HTTP 404 or DEV billing page is unconfigured.
pub(super) fn emit_portal_handoff(
    session: &account::CloudSession,
    json: bool,
) -> Result<bool, String> {
    let Some(url) = request_billing_handoff_url(session)? else {
        return Ok(false);
    };
    if json {
        print_pretty_json(&CloudPaymentUrlJson {
            account_id: session.expected_account_id.clone(),
            environment: session.env.as_str().to_owned(),
            url,
            origin_app: None,
        });
    } else {
        eprintln!("Private link for this home. Open it within five minutes. Do not share it.");
        println!("{url}");
    }
    Ok(true)
}

/// Return `Ok(None)` for older servers (HTTP 404) or unconfigured DEV billing pages so
/// the original authenticated Stripe portal route remains usable during staged deployments.
pub(super) fn request_billing_handoff_url(
    session: &account::CloudSession,
) -> Result<Option<String>, String> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Link {
        ticket: String,
    }
    let page = match session.env {
        lastdb_node::profile::endpoints::Environment::Dev => {
            let Some(url) = lastdb_node::profile::endpoints::dev_billing_page() else {
                return Ok(None);
            };
            url
        }
        lastdb_node::profile::endpoints::Environment::Prod => cloud::PAYMENT_HELP_URL,
    };
    let (status, body) = crate::block_on(
        "payment portal",
        account::exchange(
            session,
            reqwest::Method::POST,
            "/api/billing/start",
            Some(&lastdb_cloud_api::auth::EmptyRequest {}),
        ),
    )?;
    if status == 404 {
        return Ok(None);
    }
    if status == 409 {
        return Err("No subscription to manage. Run 'lastdb cloud payment status' and use 'lastdb cloud payment checkout' if your subscription ended.".into());
    }
    if status != 200 {
        return Err(format!(
            "Cannot start billing (HTTP {status}). Run 'lastdb cloud payment status'."
        ));
    }
    let link: Link = serde_json::from_slice(&body).map_err(|_| "Invalid billing link")?;
    if link.ticket.len() != 64 || !link.ticket.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("Invalid billing link".into());
    }
    Ok(Some(format!("{page}#{}", link.ticket)))
}

//! Local background sync preference, independent of account and subscription.
use super::{account, print_pretty_json, setup, CloudPaymentCommand};
use lastdb_api::cli::cloud::CloudPaymentStatusJson;
use lastdb_node::cloud;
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
    let until = until_ms
        .filter(|&ms| cloud::free_months_end_within(ms, std::time::Duration::MAX))?;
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
    parsed: &lastdb_cloud_api::auth::PaymentStatusResponse,
    account_id: String,
    environment: &str,
    json: bool,
) {
    let status = parsed.status.as_str().to_owned();
    let failed = parsed.payment_failed || setup::failed_payment(Some(&status));
    let enabled = cloud::sync_enabled(home);
    if enabled && parsed.configured {
        lastdb_node::log_sync::request_wake(home);
        setup::poke_running_daemon(explicit, home);
    }
    let report = CloudPaymentStatusJson {
        account_id,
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

/// Return false for older servers so the original authenticated Stripe route
/// remains usable during a staged deployment.
pub(super) fn print_portal_link(session: &account::CloudSession) -> Result<bool, String> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Link {
        ticket: String,
    }
    let page = match session.env {
        lastdb_node::profile::endpoints::Environment::Dev => {
            let Some(url) = lastdb_node::profile::endpoints::dev_billing_page() else {
                return Ok(false);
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
        return Ok(false);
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
    eprintln!("Private link for this home. Open it within five minutes. Do not share it.");
    println!("{page}#{}", link.ticket);
    Ok(true)
}

//! Developer Origin App earnings, LastDB Cloud billing credits, and Stripe Connect cash
//! payouts (`lastdb app earnings`, `credit`, `payout-setup`, and `payout`).

use super::account::{
    clean_str, decode_ok, exchange, exchange_idempotent, load_cloud_session, validate_stripe_url,
};
use super::print_pretty_json;
use lastdb_api::cli::developer::{BillCreditJson, EarningsJson, PayoutAccountJson, PayoutJson};
use lastdb_cloud_api::auth::{PayoutAccountStatus, MIN_BILL_CREDIT_CENTS};
use lastdb_cloud_api::route::{
    DeveloperEarningsCreditRoute, DeveloperEarningsPayoutAccountRoute,
    DeveloperEarningsPayoutRoute, DeveloperEarningsRoute,
};
use reqwest::Method;
use std::path::Path;

fn format_usd_cents(cents: u64) -> String {
    format!("${}.{:02}", cents / 100, cents % 100)
}

pub(crate) fn developer_earnings(home: &Path, json: bool) -> Result<(), String> {
    let session = load_cloud_session(home)?;
    let (status, body) = crate::block_on(
        "developer earnings",
        exchange(
            &session,
            Method::GET,
            lastdb_cloud_api::auth::DEVELOPER_EARNINGS_PATH,
            None::<&()>,
        ),
    )?;
    let parsed: lastdb_cloud_api::auth::DeveloperEarningsResponse =
        decode_ok::<DeveloperEarningsRoute>(status, &body, "developer earnings")?;
    if json {
        print_pretty_json(&EarningsJson {
            account_id: session.expected_account_id.clone(),
            environment: session.env.as_str().to_owned(),
            origin_referrals: parsed.origin_referrals,
            origin_invoices_credited: parsed.origin_invoices_credited,
            total_earned_cents: parsed.total_earned_cents,
            pending_cents: parsed.pending_cents,
            cleared_cents: parsed.cleared_cents,
            credited_cents: parsed.credited_cents,
            clawed_back_cents: parsed.clawed_back_cents,
            clearing_hold_ms: parsed.clearing_hold_days.saturating_mul(86_400_000),
            paid_out_cents: Some(parsed.paid_out_cents),
            payout_account_status: parsed
                .payout_account_status
                .map(|status| status.as_str().to_owned()),
            min_payout_cents: parsed.min_payout_cents,
        });
        return Ok(());
    }
    println!("Environment:      {}", session.env.as_str());
    println!(
        "Origin referrals: {} ({} paid months credited)",
        parsed.origin_referrals, parsed.origin_invoices_credited
    );
    println!(
        "Total earned:     {}",
        format_usd_cents(parsed.total_earned_cents)
    );
    println!(
        "Pending ({}d):    {}",
        parsed.clearing_hold_days,
        format_usd_cents(parsed.pending_cents)
    );
    println!(
        "Cleared:          {}",
        format_usd_cents(parsed.cleared_cents)
    );
    println!(
        "Credited to bill: {}",
        format_usd_cents(parsed.credited_cents)
    );
    if parsed.paid_out_cents > 0 || parsed.payout_account_status.is_some() {
        println!(
            "Paid out:         {}",
            format_usd_cents(parsed.paid_out_cents)
        );
    }
    if let Some(status) = parsed.payout_account_status {
        println!("Payout account:   {}", status.as_str());
    }
    if parsed.clawed_back_cents > 0 {
        println!(
            "Clawed back:      {}",
            format_usd_cents(parsed.clawed_back_cents)
        );
    }
    if parsed.cleared_cents >= MIN_BILL_CREDIT_CENTS {
        println!(
            "Tip: run 'lastdb app earnings credit' to apply cleared earnings toward your LastDB Cloud subscription."
        );
    }
    // The service leaves the minimum out while it does not offer cash payouts.
    let payout_offered = parsed
        .min_payout_cents
        .is_some_and(|min_payout| parsed.cleared_cents >= min_payout);
    if payout_offered {
        if parsed.payout_account_status == Some(PayoutAccountStatus::Ready) {
            println!(
                "Tip: run 'lastdb app earnings payout' to cash out cleared earnings via Stripe Connect (US)."
            );
        } else {
            println!(
                "Tip: run 'lastdb app earnings payout-setup' to set up Stripe for cash payouts (US), then 'lastdb app earnings payout'."
            );
        }
    }
    Ok(())
}

pub(crate) fn developer_bill_credit(
    home: &Path,
    amount_cents: Option<u64>,
    json: bool,
) -> Result<(), String> {
    let session = load_cloud_session(home)?;
    let payload = lastdb_cloud_api::auth::DeveloperBillCreditRequest { amount_cents };
    let (status, body) = crate::block_on(
        "developer bill credit",
        exchange_idempotent(
            &session,
            Method::POST,
            lastdb_cloud_api::auth::DEVELOPER_EARNINGS_CREDIT_PATH,
            Some(&payload),
        ),
    )?;
    let parsed: lastdb_cloud_api::auth::DeveloperBillCreditResponse =
        decode_ok::<DeveloperEarningsCreditRoute>(status, &body, "developer bill credit")?;
    let credit_id = clean_str(&parsed.credit_id, "credit_id", "developer bill credit")?;
    if json {
        print_pretty_json(&BillCreditJson {
            account_id: session.expected_account_id.clone(),
            environment: session.env.as_str().to_owned(),
            credit_id,
            amount_cents: parsed.amount_cents,
            remaining_cleared_cents: parsed.remaining_cleared_cents,
        });
        return Ok(());
    }
    println!(
        "Applied {} billing credit to your LastDB Cloud subscription (credit id: {credit_id}).",
        format_usd_cents(parsed.amount_cents)
    );
    println!(
        "Remaining cleared earnings: {}",
        format_usd_cents(parsed.remaining_cleared_cents)
    );
    Ok(())
}

pub(crate) fn developer_payout_setup(home: &Path, json: bool) -> Result<(), String> {
    let session = load_cloud_session(home)?;
    let payload = lastdb_cloud_api::auth::EmptyRequest {};
    let (status, body) = crate::block_on(
        "developer payout setup",
        exchange(
            &session,
            Method::POST,
            lastdb_cloud_api::auth::DEVELOPER_EARNINGS_PAYOUT_ACCOUNT_PATH,
            Some(&payload),
        ),
    )?;
    let parsed: lastdb_cloud_api::auth::DeveloperPayoutAccountResponse =
        decode_ok::<DeveloperEarningsPayoutAccountRoute>(status, &body, "developer payout setup")?;
    let url = clean_str(&parsed.url, "url", "developer payout setup")?;
    // Stripe serves the Express Dashboard on connect.stripe.com and hosted onboarding
    // on accounts.stripe.com.
    if parsed.status == PayoutAccountStatus::Ready {
        validate_stripe_url(&url, "connect.stripe.com")?;
    } else {
        validate_stripe_url(&url, "accounts.stripe.com")
            .or_else(|_| validate_stripe_url(&url, "connect.stripe.com"))?;
    }
    let status_wire = parsed.status.as_str().to_owned();
    if json {
        print_pretty_json(&PayoutAccountJson {
            account_id: session.expected_account_id.clone(),
            environment: session.env.as_str().to_owned(),
            status: status_wire,
            url,
            min_payout_cents: parsed.min_payout_cents,
        });
        return Ok(());
    }
    println!("Payout account: {status_wire}");
    println!(
        "Minimum payout: {}",
        format_usd_cents(parsed.min_payout_cents)
    );
    match parsed.status {
        PayoutAccountStatus::Ready => {
            println!("Stripe Express Dashboard: {url}");
        }
        _ => {
            println!("Open this Stripe-hosted link to continue payout setup: {url}");
        }
    }
    Ok(())
}

pub(crate) fn developer_payout(
    home: &Path,
    amount_cents: Option<u64>,
    json: bool,
) -> Result<(), String> {
    let session = load_cloud_session(home)?;
    let payload = lastdb_cloud_api::auth::DeveloperPayoutRequest { amount_cents };
    let (status, body) = crate::block_on(
        "developer payout",
        exchange_idempotent(
            &session,
            Method::POST,
            lastdb_cloud_api::auth::DEVELOPER_EARNINGS_PAYOUT_PATH,
            Some(&payload),
        ),
    )?;
    let parsed: lastdb_cloud_api::auth::DeveloperPayoutResponse =
        decode_ok::<DeveloperEarningsPayoutRoute>(status, &body, "developer payout")?;
    let payout_id = clean_str(&parsed.payout_id, "payout_id", "developer payout")?;
    let transfer_id = clean_str(&parsed.transfer_id, "transfer_id", "developer payout")?;
    if json {
        print_pretty_json(&PayoutJson {
            account_id: session.expected_account_id.clone(),
            environment: session.env.as_str().to_owned(),
            payout_id,
            transfer_id,
            amount_cents: parsed.amount_cents,
            remaining_cleared_cents: parsed.remaining_cleared_cents,
        });
        return Ok(());
    }
    println!(
        "Paid out {} via Stripe Connect (payout id: {payout_id}, transfer id: {transfer_id}).",
        format_usd_cents(parsed.amount_cents)
    );
    println!(
        "Remaining cleared earnings: {}",
        format_usd_cents(parsed.remaining_cleared_cents)
    );
    Ok(())
}

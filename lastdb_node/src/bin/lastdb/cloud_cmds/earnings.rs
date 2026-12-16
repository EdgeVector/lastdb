//! Developer Origin App earnings and LastDB Cloud billing credit commands
//! (`lastdb app earnings` and `lastdb app earnings credit`).

use super::account::{clean_str, decode_ok, exchange, exchange_idempotent, load_cloud_session};
use super::print_pretty_json;
use lastdb_api::cli::developer::{BillCreditJson, EarningsJson};
use lastdb_cloud_api::route::{DeveloperEarningsCreditRoute, DeveloperEarningsRoute};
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
    if parsed.clawed_back_cents > 0 {
        println!(
            "Clawed back:      {}",
            format_usd_cents(parsed.clawed_back_cents)
        );
    }
    if parsed.cleared_cents >= 100 {
        println!(
            "Tip: run 'lastdb app earnings credit' to apply cleared earnings toward your LastDB Cloud subscription."
        );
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

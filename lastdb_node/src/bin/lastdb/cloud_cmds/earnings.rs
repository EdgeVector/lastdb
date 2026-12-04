//! Developer Origin App earnings and ExeMem billing credit commands
//! (`lastdb app earnings` and `lastdb app earnings credit`).

use super::account::{clean_str, ensure_ok, exchange_json, load_cloud_session};
use super::print_pretty_json;
use reqwest::Method;
use serde_json::json;
use std::path::Path;

fn format_usd_cents(cents: u64) -> String {
    format!("${}.{:02}", cents / 100, cents % 100)
}

pub(crate) fn developer_earnings(home: &Path, json: bool) -> Result<(), String> {
    let session = load_cloud_session(home)?;
    let (status, body) = crate::block_on(
        "developer earnings",
        exchange_json(
            &session,
            Method::GET,
            exemem_cloud_api::auth::DEVELOPER_EARNINGS_PATH,
            None,
        ),
    )?;
    ensure_ok(status, &body, "developer earnings")?;
    let parsed: exemem_cloud_api::auth::DeveloperEarningsResponse = serde_json::from_value(body)
        .map_err(|_| "developer earnings response had unexpected shape")?;
    if json {
        print_pretty_json(&json!({
            "ok": true,
            "account_id": session.expected_account_id,
            "environment": session.env.as_str(),
            "origin_referrals": parsed.origin_referrals,
            "origin_invoices_credited": parsed.origin_invoices_credited,
            "total_earned_cents": parsed.total_earned_cents,
            "pending_cents": parsed.pending_cents,
            "cleared_cents": parsed.cleared_cents,
            "credited_cents": parsed.credited_cents,
            "paid_out_cents": parsed.paid_out_cents,
            "clawed_back_cents": parsed.clawed_back_cents,
            "clearing_hold_days": parsed.clearing_hold_days,
            "cash_payout_threshold_cents": parsed.cash_payout_threshold_cents,
            "cash_payout_enabled": parsed.cash_payout_enabled,
        }));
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
    println!(
        "Paid out (cash):  {}",
        format_usd_cents(parsed.paid_out_cents)
    );
    if parsed.clawed_back_cents > 0 {
        println!(
            "Clawed back:      {}",
            format_usd_cents(parsed.clawed_back_cents)
        );
    }
    if parsed.cleared_cents >= 100 {
        println!(
            "Tip: run 'lastdb app earnings credit' to apply cleared earnings toward your ExeMem subscription."
        );
    }
    if !parsed.cash_payout_enabled {
        println!(
            "Cash payouts ({}+ threshold): coming after legal/CPA sign-off.",
            format_usd_cents(parsed.cash_payout_threshold_cents)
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
    let payload =
        serde_json::to_value(exemem_cloud_api::auth::DeveloperBillCreditRequest { amount_cents })
            .map_err(|_| "cannot encode billing credit request")?;
    let (status, body) = crate::block_on(
        "developer bill credit",
        exchange_json(
            &session,
            Method::POST,
            exemem_cloud_api::auth::DEVELOPER_EARNINGS_CREDIT_PATH,
            Some(&payload),
        ),
    )?;
    ensure_ok(status, &body, "developer bill credit")?;
    let parsed: exemem_cloud_api::auth::DeveloperBillCreditResponse = serde_json::from_value(body)
        .map_err(|_| "developer bill credit response had unexpected shape")?;
    let credit_id = clean_str(&parsed.credit_id, "credit_id", "developer bill credit")?;
    if json {
        print_pretty_json(&json!({
            "ok": true,
            "account_id": session.expected_account_id,
            "environment": session.env.as_str(),
            "credit_id": credit_id,
            "amount_cents": parsed.amount_cents,
            "remaining_cleared_cents": parsed.remaining_cleared_cents,
        }));
        return Ok(());
    }
    println!(
        "Applied {} billing credit to your ExeMem subscription (credit id: {credit_id}).",
        format_usd_cents(parsed.amount_cents)
    );
    println!(
        "Remaining cleared earnings: {}",
        format_usd_cents(parsed.remaining_cleared_cents)
    );
    Ok(())
}

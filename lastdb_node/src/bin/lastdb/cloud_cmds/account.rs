//! Pseudonymous Stripe payment commands and shared cloud session client for a LastDB home.
use super::{dev_keys, print_pretty_json, CloudAccountCommand, CloudPaymentCommand};
use cloud_backup_protocol::AccountId;
use lastdb_node::cloud::load_verified_cloud_credentials;
use lastdb_node::cloud_backup_client::{build_shared_http_client, read_bounded_bytes};
use lastdb_node::profile::endpoints::Environment;
use reqwest::{Method, Url};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;
use zeroize::Zeroizing;

const MAX_JSON_BYTES: u64 = exemem_cloud_api::auth::MAX_AUTH_JSON_BYTES as u64;

pub(super) struct CloudSession {
    pub(super) env: Environment,
    pub(super) api_url: &'static str,
    pub(super) api_key: Zeroizing<String>,
    pub(super) expected_account_id: Option<String>,
}

pub(crate) fn cloud_account_command(
    data_dir: Option<PathBuf>,
    action: CloudAccountCommand,
) -> Result<(), String> {
    let data_dir_explicit = data_dir.is_some();
    let home = lastdb_node::host::resolve_home(data_dir)?;
    let session = load_cloud_session(&home)?;
    match action {
        CloudAccountCommand::Payment(cmd) => run_payment(&home, data_dir_explicit, &session, &cmd),
        CloudAccountCommand::DeveloperKey(cmd) => {
            dev_keys::run_developer_key(&home, &session, &cmd)
        }
    }
}

pub(super) fn load_cloud_session(home: &Path) -> Result<CloudSession, String> {
    let creds = load_verified_cloud_credentials(home)?.ok_or(
        "no saved cloud credentials — run 'lastdb --data-dir <home> cloud connect --env prod' first",
    )?;
    if let Some(explicit) = Environment::explicit_from_env().filter(|e| *e != creds.env) {
        return Err(format!(
            "LASTDB_ENV={} conflicts with saved {} cloud credentials in {}",
            explicit.as_str(),
            creds.env.as_str(),
            home.display()
        ));
    }
    Ok(CloudSession {
        env: creds.env,
        api_url: creds.api_url,
        api_key: creds.api_key,
        expected_account_id: creds.expected_account_id,
    })
}

struct HostedUrlSpec<'a> {
    path: &'a str,
    payload: &'a Value,
    expected_host: &'a str,
    label: &'a str,
    origin_app: Option<&'a str>,
}

fn run_payment(
    home: &Path,
    data_dir_explicit: bool,
    session: &CloudSession,
    action: &CloudPaymentCommand,
) -> Result<(), String> {
    match action {
        CloudPaymentCommand::Status { json } => {
            payment_status(home, data_dir_explicit, session, *json)
        }
        CloudPaymentCommand::Checkout {
            origin_app,
            no_origin_app,
            json,
        } => payment_checkout(home, session, origin_app.as_deref(), *no_origin_app, *json),
        CloudPaymentCommand::Portal { json } => {
            let empty = serde_json::to_value(exemem_cloud_api::auth::EmptyRequest {})
                .map_err(|_| "cannot encode empty request")?;
            payment_hosted_url(
                session,
                &HostedUrlSpec {
                    path: exemem_cloud_api::auth::PAYMENTS_PORTAL_PATH,
                    payload: &empty,
                    expected_host: "billing.stripe.com",
                    label: "payment portal",
                    origin_app: None,
                },
                *json,
            )
        }
    }
}

fn resolve_checkout_origin_app(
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
        if crate::origin_app::is_reserved_first_party(&id) {
            return Err(format!(
                "'{id}' is a reserved first-party app and cannot be set as --origin-app"
            ));
        }
        let root = crate::app_registry_index::managed::app_root(&id)?;
        crate::app_registry_index::managed::receipt(&root.join("current"))
            .map_err(|_| format!("origin app '{id}' is not installed on this home"))?;
        return Ok(Some(id));
    }
    Ok(crate::origin_app::load_recorded(home))
}

fn payment_checkout(
    home: &Path,
    session: &CloudSession,
    explicit_origin: Option<&str>,
    no_origin_app: bool,
    json: bool,
) -> Result<(), String> {
    let origin_app = resolve_checkout_origin_app(home, explicit_origin, no_origin_app)?;
    if let Some(id) = origin_app.as_deref() {
        if !json {
            eprintln!("Origin app: {id} ($1/month ExeMem share for 24 paid months)");
        }
    }
    let payload = serde_json::to_value(exemem_cloud_api::auth::PaymentCheckoutRequest {
        origin_app: origin_app.clone(),
    })
    .map_err(|_| "cannot encode payment checkout request")?;
    payment_hosted_url(
        session,
        &HostedUrlSpec {
            path: exemem_cloud_api::auth::PAYMENTS_CHECKOUT_PATH,
            payload: &payload,
            expected_host: "checkout.stripe.com",
            label: "payment checkout",
            origin_app: origin_app.as_deref(),
        },
        json,
    )
}

fn payment_status(
    home: &Path,
    data_dir_explicit: bool,
    session: &CloudSession,
    json: bool,
) -> Result<(), String> {
    let (status, body) = crate::block_on(
        "payment status",
        exchange_json(
            session,
            Method::GET,
            exemem_cloud_api::auth::PAYMENTS_STATUS_PATH,
            None,
        ),
    )?;
    ensure_ok(status, &body, "payment status")?;
    let parsed: exemem_cloud_api::auth::PaymentStatusResponse =
        serde_json::from_value(body).map_err(|_| "payment status response had unexpected shape")?;
    let user_hash = clean_str(&parsed.user_hash, "user_hash", "payment status")?;
    AccountId::try_from(user_hash.clone())
        .map_err(|_| "payment status returned an invalid account identifier".to_owned())?;
    if session
        .expected_account_id
        .as_deref()
        .is_some_and(|exp| exp != user_hash)
    {
        return Err("payment status returned a different account than this home's identity".into());
    }
    let configured = parsed.configured;
    let sub_status = clean_str(&parsed.status, "status", "payment status")?;
    let can_checkout = parsed.can_checkout;
    let can_manage = parsed.can_manage;
    let review_required = parsed.review_required;
    if !configured || sub_status == exemem_cloud_api::auth::PAYMENT_ACTIVE_STATUS {
        lastdb_node::log_sync::request_wake(home);
        super::setup::poke_running_daemon(data_dir_explicit, home);
    }
    if json {
        print_pretty_json(&json!({
            "ok": true, "account_id": user_hash, "environment": session.env.as_str(),
            "configured": configured, "status": sub_status, "can_checkout": can_checkout,
            "can_manage": can_manage, "review_required": review_required,
        }));
        return Ok(());
    }
    println!("Account:         {user_hash}");
    println!("Environment:     {}", session.env.as_str());
    println!("Configured:      {configured}");
    println!("Status:          {sub_status}");
    println!("Can checkout:    {can_checkout}");
    println!("Can manage:      {can_manage}");
    println!("Review required: {review_required}");
    Ok(())
}

fn payment_hosted_url(
    session: &CloudSession,
    spec: &HostedUrlSpec<'_>,
    json: bool,
) -> Result<(), String> {
    let (status, body) = crate::block_on(
        spec.label,
        exchange_json(session, Method::POST, spec.path, Some(spec.payload)),
    )?;
    ensure_ok(status, &body, spec.label)?;
    let parsed: exemem_cloud_api::auth::PaymentHostedUrlResponse = serde_json::from_value(body)
        .map_err(|_| format!("{} response missing valid 'url'", spec.label))?;
    let url = clean_str(&parsed.url, "url", spec.label)?;
    validate_stripe_url(&url, spec.expected_host)?;
    if json {
        let mut out = json!({
            "ok": true, "account_id": session.expected_account_id,
            "environment": session.env.as_str(), "url": url,
        });
        if let Some(id) = spec.origin_app {
            out["origin_app"] = Value::String(id.to_owned());
        }
        print_pretty_json(&out);
    } else {
        println!("{url}");
    }
    Ok(())
}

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

fn validate_stripe_url(raw: &str, expected_host: &str) -> Result<(), String> {
    if raw.is_empty() || raw.len() > 2048 || raw.chars().any(char::is_control) {
        return Err(format!("invalid hosted {expected_host} URL"));
    }
    let parsed = Url::parse(raw).map_err(|_| format!("invalid hosted {expected_host} URL"))?;
    let valid = parsed.scheme() == "https"
        && parsed.host_str() == Some(expected_host)
        && parsed.port().is_none()
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && !parsed.path().is_empty()
        && parsed.path() != "/";
    valid
        .then_some(())
        .ok_or_else(|| format!("refusing untrusted payment URL outside https://{expected_host}/"))
}

pub(super) async fn exchange_json(
    session: &CloudSession,
    method: Method,
    path: &str,
    body: Option<&Value>,
) -> Result<(u16, Value), String> {
    let full = format!("{}{path}", session.api_url.trim_end_matches('/'));
    let url = Url::parse(&full).map_err(|_| "invalid Exemem API URL")?;
    if url.scheme() != "https" || url.host_str().is_none() {
        return Err("Exemem API URL must use HTTPS".into());
    }
    let mut req = build_shared_http_client()
        .map_err(|_| "cannot construct cloud HTTP client")?
        .request(method, url.clone())
        .timeout(Duration::from_secs(30))
        .bearer_auth(session.api_key.as_str());
    if let Some(payload) = body {
        req = req.json(payload);
    }
    let resp = req.send().await.map_err(|_| "cloud API request failed")?;
    if resp.status().is_redirection() || resp.url() != &url {
        return Err("cloud API request redirected unexpectedly".into());
    }
    let status = resp.status().as_u16();
    let bytes = read_bounded_bytes(resp, MAX_JSON_BYTES)
        .await
        .map_err(|_| "cloud API response exceeded limit or failed")?;
    let parsed: Value =
        serde_json::from_slice(&bytes).map_err(|_| "cloud API response was not valid JSON")?;
    Ok((status, parsed))
}

pub(super) fn ensure_ok(status: u16, body: &Value, label: &str) -> Result<(), String> {
    if (200..300).contains(&status) && body.get("ok").and_then(Value::as_bool) == Some(true) {
        return Ok(());
    }
    if status == 401 {
        return Err(
            "cloud API key was rejected (HTTP 401) — reconnect this home with 'lastdb cloud connect'".into(),
        );
    }
    let msg = body
        .get("error")
        .or_else(|| body.get("message"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|m| !m.is_empty() && m.len() <= 256 && !m.chars().any(char::is_control));
    Err(msg.map_or_else(
        || format!("{label} failed with HTTP status {status}"),
        |detail| format!("{label} failed (HTTP {status}): {detail}"),
    ))
}

pub(super) fn clean_str(raw: &str, key: &str, label: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty() && !trimmed.chars().any(char::is_control))
        .then(|| trimmed.to_owned())
        .ok_or_else(|| format!("{label} response missing valid '{key}'"))
}

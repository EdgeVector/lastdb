//! Pseudonymous Stripe payment commands and shared cloud session client for a LastDB home.
use super::{dev_keys, print_pretty_json, CloudAccountCommand, CloudPaymentCommand};
use lastdb_api::cli::cloud::{CloudPaymentStatusJson, CloudPaymentUrlJson};
use lastdb_cloud_api::route::{
    PaymentsCheckoutRoute, PaymentsPortalRoute, PaymentsStatusRoute, Route,
};
use lastdb_cloud_api::scalar::AccountId;
use lastdb_node::cloud::load_verified_cloud_credentials;
use lastdb_node::cloud_backup_client::{
    build_shared_http_client, read_bounded_bytes, BackupTransportError,
};
use lastdb_node::profile::endpoints::Environment;
use reqwest::{Method, Url};
use std::path::{Path, PathBuf};
use std::time::Duration;
use zeroize::Zeroizing;

const MAX_JSON_BYTES: u64 = lastdb_cloud_api::auth::MAX_AUTH_JSON_BYTES as u64;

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
    match action {
        CloudAccountCommand::Databases {
            delete,
            confirm,
            cancel_delete,
            json,
        } => super::databases::run(
            &home,
            delete.as_deref(),
            confirm.as_deref(),
            cancel_delete.as_deref(),
            json,
        ),
        CloudAccountCommand::Payment(cmd) => {
            run_payment(&home, data_dir_explicit, &load_cloud_session(&home)?, &cmd)
        }
        CloudAccountCommand::DeveloperKey(cmd) => {
            dev_keys::run_developer_key(&home, &load_cloud_session(&home)?, &cmd)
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

/// One hosted payment URL request. `B` is the contract request body of `path`.
struct HostedUrlSpec<'a, B> {
    path: &'a str,
    payload: &'a B,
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
            let empty = lastdb_cloud_api::auth::EmptyRequest {};
            payment_hosted_url::<PaymentsPortalRoute, _>(
                session,
                &HostedUrlSpec {
                    path: lastdb_cloud_api::auth::PAYMENTS_PORTAL_PATH,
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
            eprintln!("Origin app: {id} ($1/month LastDB Cloud share for 24 paid months)");
        }
    }
    let payload = lastdb_cloud_api::auth::PaymentCheckoutRequest {
        origin_app: origin_app.clone(),
        usage: lastdb_node::usage::checkout_link(home),
    };
    payment_hosted_url::<PaymentsCheckoutRoute, _>(
        session,
        &HostedUrlSpec {
            path: lastdb_cloud_api::auth::PAYMENTS_CHECKOUT_PATH,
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
        exchange(
            session,
            Method::GET,
            lastdb_cloud_api::auth::PAYMENTS_STATUS_PATH,
            None::<&()>,
        ),
    )?;
    let parsed: lastdb_cloud_api::auth::PaymentStatusResponse =
        decode_ok::<PaymentsStatusRoute>(status, &body, "payment status")?;
    let account_id = clean_str(&parsed.account_id, "account_id", "payment status")?;
    AccountId::try_from(account_id.clone())
        .map_err(|_| "payment status returned an invalid account identifier".to_owned())?;
    if session
        .expected_account_id
        .as_deref()
        .is_some_and(|exp| exp != account_id)
    {
        return Err("payment status returned a different account than this home's identity".into());
    }
    let configured = parsed.configured;
    let sub_status = parsed.status.as_str().to_owned();
    let can_checkout = parsed.can_checkout;
    let can_manage = parsed.can_manage;
    let review_required = parsed.review_required;
    if !configured || parsed.status == lastdb_cloud_api::auth::SubscriptionStatus::Active {
        lastdb_node::log_sync::request_wake(home);
        super::setup::poke_running_daemon(data_dir_explicit, home);
    }
    if json {
        print_pretty_json(&CloudPaymentStatusJson {
            account_id,
            environment: session.env.as_str().to_owned(),
            configured,
            status: sub_status,
            can_checkout,
            can_manage,
            review_required,
        });
        return Ok(());
    }
    println!("Account:         {account_id}");
    println!("Environment:     {}", session.env.as_str());
    println!("Configured:      {configured}");
    println!("Status:          {sub_status}");
    println!("Can checkout:    {can_checkout}");
    println!("Can manage:      {can_manage}");
    println!("Review required: {review_required}");
    Ok(())
}

fn payment_hosted_url<
    R: Route<Reply = lastdb_cloud_api::auth::PaymentHostedUrlResponse>,
    B: serde::Serialize,
>(
    session: &CloudSession,
    spec: &HostedUrlSpec<'_, B>,
    json: bool,
) -> Result<(), String> {
    let (status, body) = crate::block_on(
        spec.label,
        exchange(session, Method::POST, spec.path, Some(spec.payload)),
    )?;
    let parsed: lastdb_cloud_api::auth::PaymentHostedUrlResponse =
        decode_ok::<R>(status, &body, spec.label)?;
    let url = clean_str(&parsed.url, "url", spec.label)?;
    validate_stripe_url(&url, spec.expected_host)?;
    if json {
        print_pretty_json(&CloudPaymentUrlJson {
            account_id: session.expected_account_id.clone(),
            environment: session.env.as_str().to_owned(),
            url,
            origin_app: spec.origin_app.map(str::to_owned),
        });
    } else {
        println!("{url}");
    }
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

/// Send one LastDB Cloud API request and return the status and the raw reply bytes.
pub(super) async fn exchange<B: serde::Serialize + ?Sized>(
    session: &CloudSession,
    method: Method,
    path: &str,
    body: Option<&B>,
) -> Result<(u16, Vec<u8>), String> {
    exchange_keyed(session, method, path, body, None).await
}

/// As [`exchange`], with an `Idempotency-Key` for an operation that must not apply twice (a
/// create or a credit). The same key goes with every retry of the one operation.
pub(super) async fn exchange_idempotent<B: serde::Serialize + ?Sized>(
    session: &CloudSession,
    method: Method,
    path: &str,
    body: Option<&B>,
) -> Result<(u16, Vec<u8>), String> {
    let key = lastdb_node::cloud::new_idempotency_key();
    exchange_keyed(session, method, path, body, Some(&key)).await
}

/// Send the request, and send it again while LastDB Cloud answers with a retryable refusal
/// (by `retryable`, or by status 429 or 503 for a code this build does not know), at most
/// `RETRY_ATTEMPTS` runs in all, after the wait the refusal names.
async fn exchange_keyed<B: serde::Serialize + ?Sized>(
    session: &CloudSession,
    method: Method,
    path: &str,
    body: Option<&B>,
    idempotency_key: Option<&str>,
) -> Result<(u16, Vec<u8>), String> {
    let mut attempt = 1;
    loop {
        let (status, bytes) =
            exchange_one(session, method.clone(), path, body, idempotency_key).await?;
        match lastdb_node::cloud::retry_wait(status, &bytes) {
            Some(wait) if attempt < lastdb_cloud_api::error::RETRY_ATTEMPTS => {
                attempt += 1;
                tokio::time::sleep(wait).await;
            }
            _ => return Ok((status, bytes)),
        }
    }
}

async fn exchange_one<B: serde::Serialize + ?Sized>(
    session: &CloudSession,
    method: Method,
    path: &str,
    body: Option<&B>,
    idempotency_key: Option<&str>,
) -> Result<(u16, Vec<u8>), String> {
    let is_inventory =
        method == Method::GET && path == lastdb_cloud_api::auth::DEVELOPER_API_KEYS_PATH;
    let full = format!("{}{path}", session.api_url.trim_end_matches('/'));
    let url = Url::parse(&full).map_err(|_| "invalid LastDB Cloud API URL")?;
    if url.scheme() != "https" || url.host_str().is_none() {
        return Err("LastDB Cloud API URL must use HTTPS".into());
    }
    let mut req = build_shared_http_client()
        .map_err(|_| "cannot construct cloud HTTP client")?
        .request(method, url.clone())
        .timeout(Duration::from_secs(30))
        .bearer_auth(session.api_key.as_str());
    if let Some(key) = idempotency_key {
        req = req.header(lastdb_cloud_api::auth::IDEMPOTENCY_KEY_HEADER, key);
    }
    if let Some(payload) = body {
        req = req.json(payload);
    }
    let resp = req.send().await.map_err(|e| {
        format!(
            "cloud API request failed: {}",
            lastdb_node::net_error::describe(&e, url.as_str())
        )
    })?;
    if resp.status().is_redirection() || resp.url() != &url {
        return Err("cloud API request redirected unexpectedly".into());
    }
    let status = resp.status().as_u16();
    let limit = if is_inventory && status == 200 {
        lastdb_cloud_api::auth::MAX_DEVELOPER_KEY_LIST_JSON_BYTES as u64
    } else {
        MAX_JSON_BYTES
    };
    let bytes = read_bounded_bytes(resp, limit).await.map_err(|error| {
        let reason = match error {
            BackupTransportError::InvalidResponse("response bytes") => {
                format!("response exceeds {limit} bytes")
            }
            BackupTransportError::Transport => "response stream failed".to_owned(),
            BackupTransportError::InvalidResponse(_) => "invalid response body".to_owned(),
            BackupTransportError::Configuration(_) => "client configuration error".to_owned(),
        };
        format!("cloud API HTTP {status}: {reason}")
    })?;
    Ok((status, bytes))
}

/// Decode one declared JSON response by route and HTTP status.
pub(super) fn decode_ok<R: Route>(
    status: u16,
    bytes: &[u8],
    label: &str,
) -> Result<R::Reply, String>
where
    R::Reply: serde::de::DeserializeOwned,
{
    lastdb_cloud_api::decode::decode_json_reply::<R>(status, bytes)
        .map_err(|refusal| lastdb_node::cloud::describe_cloud_refusal(label, &refusal))
}

pub(super) fn clean_str(raw: &str, key: &str, label: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty() && !trimmed.chars().any(char::is_control))
        .then(|| trimmed.to_owned())
        .ok_or_else(|| format!("{label} response missing valid '{key}'"))
}

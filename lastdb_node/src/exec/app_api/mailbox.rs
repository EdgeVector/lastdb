//! Permission-gated opaque transport. No invitation, database or role semantics.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use fold_db::access::AccessContext;
use serde_json::{json, Map, Value};

use super::mailbox_crypto::{decode, text};
use super::{bad, ok};
use crate::exec::{calling_app::active_app, reply::HostError};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::mailbox::{MailboxClient, MailboxError};
use crate::profile::endpoints::Environment;

const PAID_WINDOW: Duration = Duration::from_secs(3600);
const MAX_PAID_UPLOADS_PER_HOUR: usize = 256;
const MAX_PAID_UPLOAD_BYTES_PER_HOUR: usize = 64 * 1024 * 1024;
const MAX_PAID_VOUCHERS_PER_HOUR: usize = 256;

#[derive(Default)]
struct AppPaidWindow {
    uploads: VecDeque<(Instant, usize)>,
    vouchers: VecDeque<Instant>,
}

enum PaidQuota {
    Upload(usize),
    Voucher,
}

fn check_paid_app_budget(
    home: &Path,
    calling_app_id: Option<&str>,
    quota: PaidQuota,
) -> Result<(), HostError> {
    let Some(app_id) = calling_app_id else {
        return Ok(());
    };
    static BUDGETS: OnceLock<Mutex<BTreeMap<(PathBuf, String), AppPaidWindow>>> = OnceLock::new();
    let lock = BUDGETS.get_or_init(|| Mutex::new(BTreeMap::new()));
    let mut map = lock.lock().unwrap_or_else(PoisonError::into_inner);
    let now = Instant::now();
    map.retain(|_, win| {
        while win
            .uploads
            .front()
            .is_some_and(|(ts, _)| now.saturating_duration_since(*ts) >= PAID_WINDOW)
        {
            win.uploads.pop_front();
        }
        while win
            .vouchers
            .front()
            .is_some_and(|ts| now.saturating_duration_since(*ts) >= PAID_WINDOW)
        {
            win.vouchers.pop_front();
        }
        !win.uploads.is_empty() || !win.vouchers.is_empty()
    });
    let key = (home.to_path_buf(), app_id.to_owned());
    if !map.contains_key(&key) && map.len() >= lastdb_api::limits::MAX_REGISTERED_APPS {
        return Err(HostError::new(429, "mailbox upload is rate limited").with_retry_after(60));
    }
    let win = map.entry(key).or_default();
    match quota {
        PaidQuota::Upload(bytes) => {
            let used_bytes: usize = win.uploads.iter().map(|(_, b)| *b).sum();
            if win.uploads.len() >= MAX_PAID_UPLOADS_PER_HOUR
                || used_bytes.saturating_add(bytes) > MAX_PAID_UPLOAD_BYTES_PER_HOUR
            {
                return Err(
                    HostError::new(429, "mailbox upload is rate limited").with_retry_after(60)
                );
            }
            win.uploads.push_back((now, bytes));
        }
        PaidQuota::Voucher => {
            if win.vouchers.len() >= MAX_PAID_VOUCHERS_PER_HOUR {
                return Err(
                    HostError::new(429, "mailbox voucher registration is rate limited")
                        .with_retry_after(60),
                );
            }
            win.vouchers.push_back(now);
        }
    }
    Ok(())
}

pub(in crate::exec) async fn mailbox_route(
    req: &UdsRequest,
    _: &AccessContext,
    host: &Host,
) -> UdsResponse {
    match run(req, host).await {
        Ok(value) => ok(&value),
        Err(error) => super::fail(&error),
    }
}

async fn run(req: &UdsRequest, host: &Host) -> Result<Value, HostError> {
    let app = active_app();
    if let Some(app) = &app {
        if !app.extensions.contains("mailbox") {
            return Err(HostError::new(
                403,
                "the app did not declare the extension mailbox",
            ));
        }
    }
    if !crate::mailbox::enabled_for_home(&host.home) {
        return Err(HostError::new(403, "mailbox is disabled for this home"));
    }
    let calling_app_id = app.as_ref().map(|a| a.app.as_str());
    let scope_id = calling_app_id.unwrap_or("owner");
    let body: Map<String, Value> =
        serde_json::from_slice(&req.body).map_err(|_| bad("invalid mailbox request"))?;
    let action = text(&body, "action")?;
    match action {
        "identity" => super::mailbox_crypto::identity(host),
        "sign" | "verify" | "seal" | "open" => {
            super::mailbox_crypto::run(action, &body, scope_id, host)
        }
        "register_voucher" => register(&body, calling_app_id, host).await,
        "upload" => upload(&body, calling_app_id, host).await,
        "fetch" => {
            let address = encrypted_mailbox::ObjectAddress::parse(text(&body, "address")?)
                .map_err(|_| bad("invalid address"))?;
            let kind = match text(&body, "kind")? {
                "mailbox" => encrypted_mailbox::ObjectKind::Mailbox,
                "deliver" => encrypted_mailbox::ObjectKind::DeliverObject,
                _ => return Err(bad("invalid mailbox kind")),
            };
            let object =
                crate::mailbox::fetch_public(request_environment(&body, host)?, kind, &address)
                    .await
                    .map_err(refuse)?;
            Ok(json!({"ok":true,"object":object.map(|v|STANDARD.encode(v))}))
        }
        _ => Err(bad("unknown mailbox action")),
    }
}

pub(super) fn environment(host: &Host) -> Result<Environment, HostError> {
    if let Some(env) = Environment::explicit_from_env() {
        return Ok(env);
    }
    Ok(crate::cloud::load_verified_cloud_credentials(&host.home)
        .map_err(|_| bad("invalid mailbox environment"))?
        .map_or(Environment::Prod, |c| c.env))
}

fn request_environment(body: &Map<String, Value>, host: &Host) -> Result<Environment, HostError> {
    match body.get("environment") {
        None => environment(host),
        Some(Value::String(env)) => {
            Environment::try_from_str(env).map_err(|_| bad("invalid environment"))
        }
        _ => Err(bad("invalid environment")),
    }
}

fn client(body: &Map<String, Value>, host: &Host) -> Result<MailboxClient, HostError> {
    let requested = body
        .get("environment")
        .map(|_| request_environment(body, host))
        .transpose()?;
    let creds = crate::cloud::load_verified_cloud_credentials(&host.home)
        .map_err(|_| HostError::new(503, "cloud credentials unavailable"))?
        .ok_or_else(|| HostError::new(403, "mailbox upload requires a connected paid account"))?;
    if requested.is_some_and(|env| env != creds.env) {
        return Err(bad(
            "mailbox environment does not match the connected account",
        ));
    }
    MailboxClient::connect(creds.env, creds.api_key.as_str()).map_err(refuse)
}

async fn register(
    body: &Map<String, Value>,
    calling_app_id: Option<&str>,
    host: &Host,
) -> Result<Value, HostError> {
    let request = lastdb_cloud_api::mailbox::MailboxVoucherRequest {
        voucher_hash: text(body, "voucher_hash")?.into(),
        address: text(body, "address")?.into(),
        ends_at_ms: body
            .get("ends_at_ms")
            .and_then(Value::as_u64)
            .ok_or_else(|| bad("invalid ends_at_ms"))?,
    };
    let mailbox_client = client(body, host)?;
    check_paid_app_budget(&host.home, calling_app_id, PaidQuota::Voucher)?;
    mailbox_client
        .register_voucher(&request, crate::log_sync::chain_grant::now_ms())
        .await
        .map_err(refuse)?;
    Ok(json!({"ok":true}))
}

async fn upload(
    body: &Map<String, Value>,
    calling_app_id: Option<&str>,
    host: &Host,
) -> Result<Value, HostError> {
    let object = decode(body, "object")?;
    let stored = match body.get("voucher") {
        Some(v) => {
            crate::mailbox::voucher_upload(
                request_environment(body, host)?,
                v.as_str().ok_or_else(|| bad("invalid voucher"))?,
                &object,
            )
            .await
        }
        None => {
            let mailbox_client = client(body, host)?;
            check_paid_app_budget(&host.home, calling_app_id, PaidQuota::Upload(object.len()))?;
            mailbox_client.upload(&object).await
        }
    }
    .map_err(refuse)?;
    Ok(json!({"ok":true,"key":stored.key,"sha256":stored.sha256,"size":stored.size}))
}

pub(super) fn refuse(error: MailboxError) -> HostError {
    let status = match error {
        MailboxError::WriteOnce => 409,
        MailboxError::PaymentRequired | MailboxError::CrossAccount => 403,
        MailboxError::SizeExceeded => 413,
        MailboxError::Transport | MailboxError::RateLimited => 503,
        MailboxError::Status(code) if code >= 500 => 503,
        _ => 400,
    };
    HostError::new(status, error.to_string())
}

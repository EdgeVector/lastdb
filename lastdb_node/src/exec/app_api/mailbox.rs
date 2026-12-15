//! Permission-gated opaque transport. No invitation, database or role semantics.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use fold_db::access::AccessContext;
use lastdb_api::{
    ConstTrue, ErrorCode, MailboxEnvironment, MailboxFetchReply, MailboxFetchRequest, MailboxKind,
    MailboxRegisterVoucherReply, MailboxRegisterVoucherRequest, MailboxRequest, MailboxUploadReply,
    MailboxUploadRequest,
};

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

#[derive(Clone, Copy)]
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
        return Err(
            HostError::new(ErrorCode::Busy, "mailbox upload is rate limited").with_retry_after(60),
        );
    }
    let win = map.entry(key).or_default();
    match quota {
        PaidQuota::Upload(bytes) => {
            let used_bytes: usize = win.uploads.iter().map(|(_, b)| *b).sum();
            if win.uploads.len() >= MAX_PAID_UPLOADS_PER_HOUR
                || used_bytes.saturating_add(bytes) > MAX_PAID_UPLOAD_BYTES_PER_HOUR
            {
                return Err(
                    HostError::new(ErrorCode::Busy, "mailbox upload is rate limited")
                        .with_retry_after(60),
                );
            }
            win.uploads.push_back((now, bytes));
        }
        PaidQuota::Voucher => {
            if win.vouchers.len() >= MAX_PAID_VOUCHERS_PER_HOUR {
                return Err(HostError::new(
                    ErrorCode::Busy,
                    "mailbox voucher registration is rate limited",
                )
                .with_retry_after(60));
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
        Ok(response) => response,
        Err(error) => super::fail(&error),
    }
}

async fn run(req: &UdsRequest, host: &Host) -> Result<UdsResponse, HostError> {
    let app = active_app();
    if let Some(app) = &app {
        if !app.extensions.contains("mailbox") {
            return Err(HostError::new(
                ErrorCode::PermissionDenied,
                "the app did not declare the extension mailbox",
            ));
        }
    }
    if !crate::mailbox::enabled_for_home(&host.home) {
        return Err(HostError::new(
            ErrorCode::PermissionDenied,
            "mailbox is disabled for this home",
        ));
    }
    let calling_app_id = app.as_ref().map(|a| a.app.as_str());
    let scope_id = calling_app_id.unwrap_or("owner");
    let request: MailboxRequest = serde_json::from_slice(&req.body)
        .map_err(|error| super::refused_body(format!("invalid mailbox request: {error}")))?;
    use super::mailbox_crypto as crypto;
    Ok(match request {
        MailboxRequest::Identity(_) => {
            ok::<lastdb_api::route::MailboxRoute>(crypto::identity(host)?)
        }
        MailboxRequest::Sign(request) => {
            ok::<lastdb_api::route::MailboxRoute>(crypto::sign(&request, scope_id, host)?)
        }
        MailboxRequest::Verify(request) => {
            ok::<lastdb_api::route::MailboxRoute>(crypto::verify(&request, scope_id)?)
        }
        MailboxRequest::Seal(request) => {
            ok::<lastdb_api::route::MailboxRoute>(crypto::seal(&request, scope_id)?)
        }
        MailboxRequest::Open(request) => {
            ok::<lastdb_api::route::MailboxRoute>(crypto::open(&request, scope_id, host)?)
        }
        MailboxRequest::RegisterVoucher(request) => {
            ok::<lastdb_api::route::MailboxRoute>(register(&request, calling_app_id, host).await?)
        }
        MailboxRequest::Upload(request) => {
            ok::<lastdb_api::route::MailboxRoute>(upload(&request, calling_app_id, host).await?)
        }
        MailboxRequest::Fetch(request) => {
            ok::<lastdb_api::route::MailboxRoute>(fetch(&request, host).await?)
        }
    })
}

async fn fetch(request: &MailboxFetchRequest, host: &Host) -> Result<MailboxFetchReply, HostError> {
    let address = encrypted_mailbox::ObjectAddress::parse(text(&request.address, "address")?)
        .map_err(|_| bad("invalid address"))?;
    let kind = match request.kind {
        MailboxKind::Mailbox => encrypted_mailbox::ObjectKind::Mailbox,
        MailboxKind::DeliveryObject => encrypted_mailbox::ObjectKind::DeliverObject,
        MailboxKind::Unknown => return Err(bad("kind is not mailbox or delivery_object")),
    };
    let object = crate::mailbox::fetch_public(
        request_environment(request.environment, host)?,
        kind,
        &address,
    )
    .await
    .map_err(refuse)?;
    Ok(MailboxFetchReply {
        ok: ConstTrue,
        object: object.map(|bytes| STANDARD.encode(bytes)),
    })
}

pub(super) fn environment(host: &Host) -> Result<Environment, HostError> {
    if let Some(env) = Environment::explicit_from_env() {
        return Ok(env);
    }
    Ok(crate::cloud::load_verified_cloud_credentials(&host.home)
        .map_err(|_| bad("invalid mailbox environment"))?
        .map_or(Environment::Prod, |c| c.env))
}

/// The environment of a node environment, in the terms of the contract.
pub(super) const fn wire_environment(env: Environment) -> MailboxEnvironment {
    match env {
        Environment::Dev => MailboxEnvironment::Dev,
        Environment::Prod => MailboxEnvironment::Prod,
    }
}

fn node_environment(env: MailboxEnvironment) -> Result<Environment, HostError> {
    match env {
        MailboxEnvironment::Dev => Ok(Environment::Dev),
        MailboxEnvironment::Prod => Ok(Environment::Prod),
        MailboxEnvironment::Unknown => Err(bad("environment is not dev or prod")),
    }
}

fn request_environment(
    requested: Option<MailboxEnvironment>,
    host: &Host,
) -> Result<Environment, HostError> {
    match requested {
        None => environment(host),
        Some(env) => node_environment(env),
    }
}

fn client(requested: Option<MailboxEnvironment>, host: &Host) -> Result<MailboxClient, HostError> {
    let requested = requested.map(node_environment).transpose()?;
    let creds = crate::cloud::load_verified_cloud_credentials(&host.home)
        .map_err(|_| HostError::new(ErrorCode::Busy, "cloud credentials unavailable"))?
        .ok_or_else(|| {
            HostError::new(
                ErrorCode::PermissionDenied,
                "mailbox upload requires a connected paid account",
            )
        })?;
    if requested.is_some_and(|env| env != creds.env) {
        return Err(bad(
            "mailbox environment does not match the connected account",
        ));
    }
    MailboxClient::connect(creds.env, creds.api_key.as_str()).map_err(refuse)
}

async fn register(
    request: &MailboxRegisterVoucherRequest,
    calling_app_id: Option<&str>,
    host: &Host,
) -> Result<MailboxRegisterVoucherReply, HostError> {
    let voucher = lastdb_cloud_api::mailbox::MailboxVoucherRequest {
        voucher_hash: text(&request.voucher_hash, "voucher_hash")?.into(),
        address: text(&request.address, "address")?.into(),
        ends_at_ms: request.ends_at_ms,
    };
    let mailbox_client = client(request.environment, host)?;
    check_paid_app_budget(&host.home, calling_app_id, PaidQuota::Voucher)?;
    mailbox_client
        .register_voucher(&voucher, crate::log_sync::chain_grant::now_ms())
        .await
        .map_err(refuse)?;
    Ok(MailboxRegisterVoucherReply { ok: ConstTrue })
}

async fn upload(
    request: &MailboxUploadRequest,
    calling_app_id: Option<&str>,
    host: &Host,
) -> Result<MailboxUploadReply, HostError> {
    let object = decode(&request.object, "object")?;
    let stored = if let Some(voucher) = request.voucher.as_deref() {
        crate::mailbox::voucher_upload(
            request_environment(request.environment, host)?,
            voucher,
            &object,
        )
        .await
    } else {
        let mailbox_client = client(request.environment, host)?;
        check_paid_app_budget(&host.home, calling_app_id, PaidQuota::Upload(object.len()))?;
        mailbox_client.upload(&object).await
    }
    .map_err(refuse)?;
    Ok(MailboxUploadReply {
        ok: ConstTrue,
        key: stored.key,
        sha256: stored.sha256,
        size: stored.size,
    })
}

pub(super) fn refuse(error: MailboxError) -> HostError {
    let code = match error {
        MailboxError::WriteOnce => ErrorCode::Conflict,
        MailboxError::PaymentRequired | MailboxError::CrossAccount => ErrorCode::PermissionDenied,
        MailboxError::SizeExceeded => ErrorCode::TooLarge,
        MailboxError::Transport | MailboxError::RateLimited => ErrorCode::Busy,
        MailboxError::Status(status) if status >= 500 => ErrorCode::Busy,
        _ => ErrorCode::InvalidRequest,
    };
    HostError::new(code, error.to_string())
}

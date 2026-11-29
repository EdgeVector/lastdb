//! Local open-link mint for People consent-code hand-off.
//!
//! Membership is the signed grant chain (`grant` / `revoke` / `grants`). There
//! is no ExeMem share/members or sealed-invitation route.
use super::*;
use crate::host::owned;
use crate::lastdb_uds::uds_router::method_not_allowed_response;
use crate::log_sync::CloudState;
use std::path::Path;

const NO_ACCOUNT: &str = "this node has no cloud account";
pub(super) const RETRY_AFTER_SECS: u64 = 2;

#[derive(Clone, Copy)]
enum ConfigError {
    PaymentRequired,
    Unconfirmed,
    /// The node has no usable cloud account. The caller does not wait.
    NoAccount,
}

/// Classify a cloud failure by the node's saved cloud credentials.
/// `Unconfirmed` remains when credentials exist or could not be verified.
fn cloud_failure(home: &Path, error: &str) -> ConfigError {
    if error == crate::cloud::PAYMENT_REQUIRED_MESSAGE {
        return ConfigError::PaymentRequired;
    }
    match crate::cloud::load_verified_cloud_credentials(home) {
        Ok(Some(creds)) if creds.connection.is_some() => ConfigError::Unconfirmed,
        Ok(Some(_) | None) => ConfigError::NoAccount,
        Err(_) => ConfigError::Unconfirmed,
    }
}

pub(super) enum Route {
    Link,
}

impl Route {
    pub(super) fn parse(path: &str) -> Option<Self> {
        match path {
            "share/link" => Some(Self::Link),
            _ => None,
        }
    }
}

pub(super) fn execute(
    route: Route,
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
    selector: &str,
) -> UdsResponse {
    let entry = match owned::find_shareable(&host.home, selector) {
        Ok(entry) => entry,
        Err(message) => {
            let status = match message.as_str() {
                "database registry is unavailable" => 503,
                "database is not registered on this node" => 404,
                _ => 403,
            };
            return error_response(status, &message, ctx);
        }
    };
    match (route, req.method.as_str()) {
        (Route::Link, "POST") => link(req, ctx, host, &entry),
        (Route::Link, _) => method_not_allowed_response("POST"),
    }
}

fn link(req: &UdsRequest, ctx: &AccessContext, host: &Host, entry: &owned::Entry) -> UdsResponse {
    if !req.body.is_empty() {
        return error_response(400, "invalid sharing request", ctx);
    }
    if let Err(error) = ensure_enrolled(host, &entry.id) {
        return render(Err(host_error(error)), ctx);
    }
    match crate::share_link::issue(host, entry) {
        Ok(token) => render(
            Ok(json!({
                "databaseId": entry.id,
                "link": token,
            })),
            ctx,
        ),
        Err(error) => link_error(host, &error, ctx),
    }
}

fn ensure_enrolled(host: &Host, database_id: &str) -> Result<(), ConfigError> {
    if payment_blocked(host, database_id) {
        return Err(ConfigError::PaymentRequired);
    }
    match crate::log_sync::wait_for_enrollment(host, database_id) {
        CloudState::Enrolled => Ok(()),
        CloudState::NoAccount => Err(ConfigError::NoAccount),
    }
}

fn payment_blocked(host: &Host, database_id: &str) -> bool {
    host.cloud_sync.snapshot().payment_hold
        && crate::log_sync::database_cloud_state(&host.home, database_id) == CloudState::Enrolled
}

fn link_error(
    host: &Host,
    error: &crate::share_link::IssueError,
    ctx: &AccessContext,
) -> UdsResponse {
    let (status, message) = error.status();
    if error.is_cloud_connection() {
        let failure = cloud_failure(&host.home, message);
        return render(Err(host_error(failure)), ctx);
    }
    error_response(status, message, ctx)
}

fn host_error(error: ConfigError) -> HostError {
    let retry = matches!(error, ConfigError::Unconfirmed).then_some(RETRY_AFTER_SECS);
    let (status, code, body) = match error {
        ConfigError::PaymentRequired => (
            402,
            "payment_required".to_owned(),
            json!({
                "reason": crate::cloud::PAYMENT_REQUIRED_MESSAGE,
                "message": crate::cloud::PAYMENT_REQUIRED_MESSAGE,
            }),
        ),
        ConfigError::NoAccount => (
            409,
            "no_cloud_account".to_owned(),
            json!({ "message": NO_ACCOUNT }),
        ),
        ConfigError::Unconfirmed => (
            503,
            "share_configuration_unconfirmed".to_owned(),
            json!({ "message": "share configuration is not confirmed" }),
        ),
    };
    let mut body = body;
    body["ok"] = json!(false);
    body["error"] = json!(code);
    let built = HostError::structured(status, code, body);
    match retry {
        Some(seconds) => built.with_retry_after(seconds),
        None => built,
    }
}

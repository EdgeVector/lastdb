//! Local open-link mint for People consent-code hand-off.
//!
//! Membership is the signed grant chain (`grant` / `grants`). There
//! is no ExeMem share/members or sealed-invitation route.
use super::*;
use crate::host::databases::Database;
use crate::lastdb_uds::uds_router::method_not_allowed_response;
use crate::log_sync::CloudState;
use serde_json::json;
use std::path::Path;

const NO_ACCOUNT: &str = "this node has no cloud account";
pub(super) const RETRY_AFTER_SECS: u64 = lastdb_api::limits::SHARE_RETRY_AFTER_SECS;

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
    // Any database of this node, through the one selector.
    let database = match super::app_api::target(Some(selector), host) {
        Ok(target) => host.databases.get(&target.id),
        Err(error) => return render_err(&error, ctx),
    };
    let Some(database) = database else {
        return error_response(503, "database store is unavailable", ctx);
    };
    match (route, req.method.as_str()) {
        (Route::Link, "POST") => link(req, ctx, host, &database),
        (Route::Link, _) => method_not_allowed_response("POST"),
    }
}

/// What a link is refused with where `admit` does not let this node's key make grants.
const MAY_NOT_SHARE: &str = "this node's key may not share this database";

/// Make a link for `database`. The node asks what its key may do there: a link is of use
/// with a grant, and the node that makes grants is the one that makes the link. Every database
/// (including the default database) is sealed with its own read key, and the same rule decides
/// each of them: what the signed grants let this node's key do there.
fn link(req: &UdsRequest, ctx: &AccessContext, host: &Host, database: &Database) -> UdsResponse {
    if !req.body.is_empty() {
        return error_response(400, "invalid sharing request", ctx);
    }
    let id = database.id.as_str();
    let author = crate::database_author::of(&host.home, id);
    if author
        .as_ref()
        .is_some_and(|author| !author.writes_directly())
    {
        return error_response(403, MAY_NOT_SHARE, ctx);
    }
    if let Err(error) = ensure_enrolled(host, id) {
        return render_err(&host_error(error), ctx);
    }
    if author.is_none() && !matches!(database.keys, crate::host::databases::KeySource::SeedAndId) {
        return error_response(403, MAY_NOT_SHARE, ctx);
    }
    match crate::share_link::issue(host, database) {
        Ok(token) => json_ok(&lastdb_api::DatabasesShareLinkReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            database_id: id.to_owned(),
            link: token,
        }),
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
        return render_err(&host_error(failure), ctx);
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

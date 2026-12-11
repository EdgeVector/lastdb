//! Local owner-authorized content-key export.
//!
//! Membership is the signed grant chain (`grant` / `grants`). There
//! is no LastDB Cloud share/members or sealed-invitation route.
use std::path::Path;

use fold_db::access::AccessContext;
use lastdb_api::tags::ConstFalse;
use lastdb_api::{
    DatabasesShareLinkReply, Error, ErrorCode, ErrorDetail, ErrorDetailShareConfiguration,
    ShareConfigurationCode,
};

use super::reply::HostError;
use crate::host::databases::Database;
use crate::host::Host;
use crate::log_sync::CloudState;

const NO_ACCOUNT: &str = "this node has no cloud account";
pub(super) const RETRY_AFTER_SECS: u64 = super::reply::SHARE_RETRY_AFTER_SECS;

#[derive(Clone, Copy)]
enum ConfigError {
    Unconfirmed,
    /// The node has no usable cloud account. The caller does not wait.
    NoAccount,
}

/// Classify a cloud failure by the node's saved cloud credentials.
/// `Unconfirmed` remains when credentials exist or could not be verified.
fn cloud_failure(home: &Path) -> ConfigError {
    match crate::cloud::load_verified_cloud_credentials(home) {
        Ok(Some(creds)) if creds.connection.is_some() => ConfigError::Unconfirmed,
        Ok(Some(_) | None) => ConfigError::NoAccount,
        Err(_) => ConfigError::Unconfirmed,
    }
}

/// `POST /api/databases/{database}/share/link` on any database of this node, through the one
/// selector.
pub(super) fn share_link(
    selector: &str,
    ctx: &AccessContext,
    host: &Host,
) -> Result<DatabasesShareLinkReply, Error> {
    let target = super::app_api::target(Some(selector), host)?;
    let database = host
        .databases
        .get(&target.id)
        .ok_or_else(|| HostError::new(503, "database store is unavailable"))?;
    Ok(link(ctx, host, &database)?)
}

/// What a link is refused with where `admit` does not let this node's key make grants.
const MAY_NOT_SHARE: &str = "this node's key may not share this database";

/// Make a link for `database`. The node asks what its key may do there: a link is of use
/// with a grant, and the node that makes grants is the one that makes the link. Every database
/// (including the default database) is sealed with its own read key, and the same rule decides
/// each of them: what the signed grants let this node's key do there.
/// Minting checks local authority and saved connection metadata. Current payment,
/// publication and delivery are checked by their respective cloud operations;
/// retained sync errors remain diagnostic history for their own databases.
fn link(
    ctx: &AccessContext,
    host: &Host,
    database: &Database,
) -> Result<DatabasesShareLinkReply, HostError> {
    let id = database.id.as_str();
    let author = crate::database_author::of(&host.home, id);
    if author
        .as_ref()
        .is_some_and(|author| !author.writes_directly())
    {
        return Err(HostError::new(403, MAY_NOT_SHARE));
    }
    ensure_enrolled(host, id).map_err(host_error)?;
    if author.is_none() && !matches!(database.keys, crate::host::databases::KeySource::SeedAndId) {
        return Err(HostError::new(403, MAY_NOT_SHARE));
    }
    match crate::share_link::issue(host, database) {
        Ok(token) => Ok(DatabasesShareLinkReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            database_id: id.to_owned(),
            link: token,
        }),
        Err(error) => Err(link_error(host, &error)),
    }
}

fn ensure_enrolled(host: &Host, database_id: &str) -> Result<(), ConfigError> {
    match crate::log_sync::wait_for_enrollment(host, database_id) {
        CloudState::Enrolled => Ok(()),
        CloudState::NoAccount => Err(ConfigError::NoAccount),
    }
}

fn link_error(host: &Host, error: &crate::share_link::IssueError) -> HostError {
    if error.is_cloud_connection() {
        return host_error(cloud_failure(&host.home));
    }
    let (status, message) = error.status();
    HostError::new(status, message)
}

fn host_error(error: ConfigError) -> HostError {
    let (status, code, detail_code, message) = match error {
        ConfigError::NoAccount => (
            409,
            ErrorCode::NoCloudAccount,
            ShareConfigurationCode::NoCloudAccount,
            NO_ACCOUNT,
        ),
        ConfigError::Unconfirmed => (
            503,
            ErrorCode::ShareConfigurationUnconfirmed,
            ShareConfigurationCode::ShareConfigurationUnconfirmed,
            "share configuration is not confirmed",
        ),
    };
    let refusal = HostError::new(status, message)
        .with_code(code.as_str())
        .with_detail(ErrorDetail::ShareConfiguration(
            ErrorDetailShareConfiguration {
                ok: ConstFalse,
                error: detail_code,
                message: message.to_owned(),
            },
        ));
    match error {
        ConfigError::Unconfirmed => refusal.with_retry_after(RETRY_AFTER_SECS),
        ConfigError::NoAccount => refusal,
    }
}

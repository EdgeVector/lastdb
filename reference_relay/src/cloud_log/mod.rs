//! Direct Sync on this machine: the signed `cloud-log` routes and the objects behind them.
//!
//! One lock covers every call, so each one sees and leaves a complete state. An object is a plain
//! file under its contract key ([`cloud_log_storage::ObjectKey`]). Its lease says who asked for it
//! and whether it arrived. The rules of the objects and of the directory files are those of
//! `cloud_log_storage`; the access rule is `mutation_log::admit`, asked in `gate.rs`.

mod disk;
mod object_http;
mod place;
mod publish;
mod upload;

use std::sync::Arc;

use axum::middleware;
use axum::routing::{get, post, put, MethodRouter};
use axum::Router;
use cloud_log_storage as contract;
use mutation_log::{DatabaseId, NodeKey, Operation};
use relay_protocol::error_fields;

use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::AppState;

pub(crate) use disk::{load_grants, CloudLog};

/// Where the presigned uploads go: `{OBJECT_UPLOAD_PATH}/{key}`.
pub(crate) const OBJECT_UPLOAD_PATH: &str = relay_protocol::relay_path!("cloud-log/upload");

/// The signed routes of this module. The request layer authenticates each of them.
const SIGNED: [&str; 7] = [
    relay_protocol::CLOUD_LOG_PUT_PATH,
    contract::CLOUD_LOG_CREATE_PATH,
    contract::CLOUD_LOG_LIST_PATH,
    contract::CLOUD_LOG_DROP_PATH,
    contract::CLOUD_LOG_LOCATION_PATH,
    contract::CLOUD_LOG_PREFIX_ACTIVATE_PATH,
    contract::CLOUD_LOG_PREFIX_DROP_PATH,
];

pub(crate) fn is_signed(path: &str) -> bool {
    SIGNED.contains(&path)
}

pub(crate) fn routes(router: Router<Arc<AppState>>) -> Router<Arc<AppState>> {
    // As every other route that changes the store, these run to their end.
    let detached =
        |route: MethodRouter<Arc<AppState>>| route.layer(middleware::from_fn(crate::run_detached));
    router
        .route(
            relay_protocol::CLOUD_LOG_PUT_PATH,
            detached(post(upload::put)),
        )
        .route(
            contract::CLOUD_LOG_CREATE_PATH,
            detached(post(place::create)),
        )
        .route(contract::CLOUD_LOG_LIST_PATH, post(place::list))
        .route(contract::CLOUD_LOG_DROP_PATH, detached(post(place::drop)))
        .route(contract::CLOUD_LOG_LOCATION_PATH, post(place::location))
        .route(
            contract::CLOUD_LOG_PREFIX_ACTIVATE_PATH,
            detached(post(place::activate)),
        )
        .route(
            contract::CLOUD_LOG_PREFIX_DROP_PATH,
            detached(post(place::drop_prefix)),
        )
        // The object-store stand-in: presigned uploads, and reads without a signature.
        .route(
            &format!("{OBJECT_UPLOAD_PATH}/{{*key}}"),
            put(object_http::upload),
        )
        .route("/r2-sync/{*key}", get(object_http::read))
}

/// Who calls, and whose storage the call is about.
pub(super) struct Access {
    pub(super) database: DatabaseId,
    pub(super) locator: String,
    pub(super) is_owner: bool,
}

fn denied() -> ApiError {
    ApiError::forbidden("direct_r2.owner")
}

/// The owner of `id`, who must be the caller or have admitted the caller to `operation`.
async fn admitted_owner(
    state: &AppState,
    id: &str,
    caller: &NodeKey,
    operation: Operation<'_>,
) -> ApiResult<(DatabaseId, NodeKey)> {
    let database = gate::parse_id(id, error_fields::DATABASE_ID)?;
    let grants = state.grants.lock().await;
    gate::admit(&grants, &database, caller, operation)?;
    let creation = grants.creation(&database).ok_or_else(denied)?;
    Ok((database, creation.owner))
}

/// Admit an upload or cleanup by `caller`. The first upload of an owner binds its locator.
async fn access(
    state: &AppState,
    id: &str,
    caller: &NodeKey,
    locator: &str,
    operation: Operation<'_>,
) -> ApiResult<Access> {
    let (database, owner) = admitted_owner(state, id, caller, operation).await?;
    let is_owner = owner == *caller;
    match state.cloud_log.locator(&owner).await? {
        Some(held) if held == locator => {}
        None if is_owner => state.cloud_log.bind_locator(&owner, locator).await?,
        _ => return Err(denied()),
    }
    Ok(Access {
        database,
        locator: locator.to_owned(),
        is_owner,
    })
}

async fn owner_access(
    state: &AppState,
    id: &str,
    caller: &NodeKey,
    locator: &str,
) -> ApiResult<Access> {
    let access = access(state, id, caller, locator, Operation::BlobPut).await?;
    if access.is_owner {
        Ok(access)
    } else {
        Err(denied())
    }
}

//! Create a database, say where it is, move it to another prefix, and list or drop its objects.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::Json;
use cloud_log_storage::{
    directory::{AnnouncementKind, Directory},
    CloudLogCreate, CloudLogCreated, CloudLogDrop, CloudLogDropped, CloudLogList, CloudLogListed,
    CloudLogLocation, CloudLogLocationRequest, CloudLogPrefixActivate, CloudLogPrefixActivated,
    CloudLogPrefixDrop, SnapshotPlace, StoredObject, StreamEnd, WriteTarget,
};
use mutation_log::{verify_creation, Operation};
use relay_protocol::error_fields;

use super::{admitted_owner, owner_access, Access};
use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::{parse_body, AppState};

/// Objects in one page of `cloud-log/list`.
const LIST_PAGE: usize = 1000;

fn bad_target(_: String) -> ApiError {
    ApiError::invalid("direct_r2.target")
}

/// Hold the signed creation of a database, or confirm that it is held already.
pub(super) async fn create(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<CloudLogCreated>> {
    let req: CloudLogCreate = parse_body(&body)?;
    req.validate(&caller.database_id, &caller.signer.to_hex())
        .map_err(|_| ApiError::invalid(error_fields::ENTRIES_CREATION))?;
    let _turn = state.cloud_log.lock.lock().await;
    let database = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    let creation = verify_creation(&database, &req.creation).map_err(ApiError::invalid)?;
    let held = state.grants.lock().await.creation(&database);
    if held.is_some_and(|held| held != creation) {
        return Err(ApiError::forbidden(error_fields::ENTRIES_CREATION));
    }
    if held.is_none() {
        let mut row = state.cloud_log.database(&req.database_id).await?;
        row.creation = Some(req.creation.clone());
        state
            .cloud_log
            .save_database(&req.database_id, &row)
            .await?;
        let mut grants = state.grants.lock().await;
        grants.install_creation(database, creation);
    }
    Ok(Json(CloudLogCreated {
        database_id: req.database_id,
        creation_id: req.creation.id().to_hex(),
        created: held.is_none(),
    }))
}

pub(super) async fn location(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<CloudLogLocation>> {
    let req: CloudLogLocationRequest = parse_body(&body)?;
    req.validate(&caller.database_id).map_err(bad_target)?;
    let _turn = state.cloud_log.lock.lock().await;
    let (_, owner) =
        admitted_owner(&state, &req.database_id, &caller.signer, Operation::Read).await?;
    let mut row = state.cloud_log.database(&req.database_id).await?;
    // Only a node that follows a move hears of a snapshot that is still to come.
    if !req.moving {
        if let Some(last) = row.snapshot.take() {
            row.prefix = last.prefix;
            row.epoch = last.prefix_epoch;
        }
    }
    let without_prefix = row.prefix.is_none()
        || row
            .snapshot
            .as_ref()
            .is_some_and(|last| last.prefix.is_none());
    let owner_locator = if without_prefix {
        state.cloud_log.locator(&owner).await?
    } else {
        None
    };
    Ok(Json(CloudLogLocation {
        database_id: req.database_id,
        prefix: row.prefix,
        prefix_epoch: row.epoch,
        owner_locator,
        snapshot: row.snapshot,
    }))
}

/// The directory file `target` under `prefix`, which must be stored.
async fn directory(
    state: &AppState,
    access: &Access,
    target: WriteTarget,
    prefix: Option<&str>,
) -> ApiResult<Directory> {
    let missing = || ApiError::conflict("direct_r2.directory");
    let key = target.key_at(&access.locator, prefix).map_err(bad_target)?;
    let raw = state
        .cloud_log
        .object(key.as_str())
        .await?
        .ok_or_else(missing)?;
    Directory::parse(&raw).map_err(|_| missing())
}

/// Move a database to a prefix that the owner prepared. With `open` its snapshot is still to come.
pub(super) async fn activate(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<CloudLogPrefixActivated>> {
    let req: CloudLogPrefixActivate = parse_body(&body)?;
    req.validate(&caller.database_id).map_err(bad_target)?;
    let _turn = state.cloud_log.lock.lock().await;
    let id = req.database_id.as_str();
    let access = owner_access(&state, id, &caller.signer, &req.owner_locator).await?;
    let mut row = state.cloud_log.database(id).await?;
    if row.snapshot.is_some()
        || row.epoch != req.expected_epoch
        || row.prefix.as_ref() == Some(&req.prefix)
    {
        return Err(ApiError::conflict("direct_r2.prefix_epoch"));
    }
    let database_id = req.database_id.clone();
    let streams = WriteTarget::Streams { database_id };
    directory(&state, &access, streams, Some(&req.prefix)).await?;
    if !req.open {
        let database_id = req.database_id.clone();
        let latest = WriteTarget::Latest { database_id };
        directory(&state, &access, latest, Some(&req.prefix)).await?;
    }
    let retired_prefix = row.prefix.replace(req.prefix.clone());
    if req.open {
        row.snapshot = Some(SnapshotPlace {
            prefix: retired_prefix.clone(),
            prefix_epoch: row.epoch,
        });
    }
    row.epoch += 1;
    state.cloud_log.save_database(id, &row).await?;
    for file in req.ends.iter().filter(|file| {
        file.is_bundle_file() && file.database_id() == Some(req.database_id.as_str())
    }) {
        let key = file
            .key_at(&access.locator, retired_prefix.as_deref())
            .map_err(bad_target)?;
        if let Some(end) = key.stream_end() {
            state
                .cloud_log
                .change_stream_end(end.as_str(), |held| {
                    held.map(|held| StreamEnd {
                        moved: true,
                        ..held
                    })
                })
                .await?;
        }
    }
    Ok(Json(CloudLogPrefixActivated {
        prefix: req.prefix,
        prefix_epoch: row.epoch,
        retired_prefix,
    }))
}

pub(super) async fn list(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<CloudLogListed>> {
    let req: CloudLogList = parse_body(&body)?;
    req.validate(&caller.database_id).map_err(bad_target)?;
    let _turn = state.cloud_log.lock.lock().await;
    let id = req.database_id.as_str();
    owner_access(&state, id, &caller.signer, &req.owner_locator).await?;
    let (leases, next) = state
        .cloud_log
        .leases(id, req.after.as_deref(), LIST_PAGE)
        .await?;
    let objects = leases
        .into_iter()
        .map(|lease| StoredObject {
            prefix: lease.request.prefix,
            target: lease.request.target,
            bytes: lease.request.bytes,
        })
        .collect();
    let drops = state.cloud_log.database(id).await?.drops;
    Ok(Json(CloudLogListed {
        objects,
        drops,
        next,
    }))
}

/// Remove objects that the newest snapshot replaces, while it is the newest.
pub(super) async fn drop(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<CloudLogDropped>> {
    let req: CloudLogDrop = parse_body(&body)?;
    req.validate(&caller.database_id).map_err(bad_target)?;
    let _turn = state.cloud_log.lock.lock().await;
    let id = req.database_id.as_str();
    let access = owner_access(&state, id, &caller.signer, &req.owner_locator).await?;
    let database_id = req.database_id.clone();
    let latest = WriteTarget::Latest { database_id };
    let latest = directory(&state, &access, latest, req.prefix.as_deref()).await?;
    let newest = latest.entries.iter().any(|fact| {
        matches!(&fact.kind, AnnouncementKind::Snapshot { revision, manifest_id, .. }
            if *revision == req.revision && *manifest_id == req.manifest_id)
    });
    if !newest {
        return Err(ApiError::conflict("direct_r2.latest"));
    }
    remove(&state, &access, req.prefix.as_deref(), &req.targets).await
}

/// Remove objects from a prefix that is no longer in use.
pub(super) async fn drop_prefix(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<CloudLogDropped>> {
    let req: CloudLogPrefixDrop = parse_body(&body)?;
    req.validate(&caller.database_id).map_err(bad_target)?;
    let _turn = state.cloud_log.lock.lock().await;
    let id = req.database_id.as_str();
    let access = owner_access(&state, id, &caller.signer, &req.owner_locator).await?;
    let row = state.cloud_log.database(id).await?;
    if row.snapshot.is_some() || row.prefix.is_none() || row.prefix == req.prefix {
        return Err(ApiError::conflict("direct_r2.prefix_active"));
    }
    remove(&state, &access, req.prefix.as_deref(), &req.targets).await
}

async fn remove(
    state: &AppState,
    access: &Access,
    prefix: Option<&str>,
    targets: &[WriteTarget],
) -> ApiResult<Json<CloudLogDropped>> {
    let id = access.database.to_hex();
    let mut row = state.cloud_log.database(&id).await?;
    // The count goes up first: a publisher then sees every drop that may have begun.
    row.drops += 1;
    state.cloud_log.save_database(&id, &row).await?;
    let (dropped, released_bytes) = state
        .cloud_log
        .remove_objects(&id, &access.locator, prefix, targets)
        .await?;
    Ok(Json(CloudLogDropped {
        dropped,
        released_bytes,
    }))
}

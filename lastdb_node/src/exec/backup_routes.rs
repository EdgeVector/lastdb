//! Owner-only backup snapshot, reclaim sweep, and cloud sync wake routes.

use fold_db::access::AccessContext;
use lastdb_api::{
    BackupSnapshotGetReply, BackupSnapshotPostReply, BackupSnapshotQuery, BackupSnapshotRequest,
    CloudWakeReply, Error,
};

use super::admin_routes::require_owner;
use super::reply::HostError;
use crate::host::Host;

/// `POST /api/backup/snapshot {"database": "personal"}` asks for a snapshot of the
/// personal database now, or of a shared database this node owns when `database` is
/// its id, and returns the nonce of the request. `GET` with that nonce (and the same
/// `database`, the personal database by default) reports whether it is done. With `"reclaim": true` the request is for a
/// sweep instead (`lastdb backup reclaim`): the relay drops every stored file that
/// the newest snapshot and the entries after it do not name. `GET` with
/// `reclaim=<nonce>` reports on that request.
pub(super) fn snapshot_status(
    query: BackupSnapshotQuery,
    ctx: &AccessContext,
    host: &Host,
) -> Result<BackupSnapshotGetReply, Error> {
    require_owner(ctx, "backup snapshot is owner-only")?;
    let database = query.database.filter(|d| !d.is_empty());
    if let Some(nonce) = query.reclaim {
        if nonce.is_empty() {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                "the reclaim query parameter is required",
            )
            .into());
        }
        return crate::log_sync::reclaim_status(
            host,
            database.as_deref(),
            &nonce,
            ctx.user_id.clone(),
        )
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::Busy, e).into());
    }
    let nonce = query.nonce.unwrap_or_default();
    if nonce.is_empty() {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "the nonce query parameter is required",
        )
        .into());
    }
    crate::log_sync::snapshot_status(host, database.as_deref(), &nonce, ctx.user_id.clone())
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::Busy, e).into())
}

/// `POST /api/backup/snapshot`.
pub(super) async fn snapshot_request(
    body: BackupSnapshotRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<BackupSnapshotPostReply, Error> {
    require_owner(ctx, "backup snapshot is owner-only")?;
    Ok(backup_snapshot_post(body, ctx, host).await?)
}

async fn backup_snapshot_post(
    body: BackupSnapshotRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<BackupSnapshotPostReply, HostError> {
    if body.reclaim && body.erase_old_backup {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "erase_old_backup applies to a snapshot request, not to a sweep",
        ));
    }
    if body.erase_relay_copy {
        if body.reclaim || body.erase_old_backup {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                "erase_relay_copy is a request of its own: do not combine it with reclaim or erase_old_backup",
            ));
        }
        let database_id = crate::log_sync::erase_database_copy(host, body.database.as_deref())
            .await
            .map_err(|e| HostError::new(lastdb_api::ErrorCode::Conflict, e))?;
        return Ok(BackupSnapshotPostReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            database_id,
            nonce: String::new(),
        });
    }
    let asked = if body.reclaim {
        crate::log_sync::request_reclaim(host, body.database.as_deref())
    } else if body.erase_old_backup {
        crate::log_sync::request_snapshot_erasing(host, body.database.as_deref())
    } else {
        crate::log_sync::request_snapshot(host, body.database.as_deref())
    };
    let (database_id, nonce) = asked.map_err(|e| {
        let code = match e.as_str() {
            crate::log_sync::SNAPSHOT_NOT_ADMITTED => lastdb_api::ErrorCode::PermissionDenied,
            "database is not registered on this node" => lastdb_api::ErrorCode::NotFound,
            "invalid database identifier" => lastdb_api::ErrorCode::InvalidRequest,
            _ => lastdb_api::ErrorCode::Busy,
        };
        HostError::new(code, e)
    })?;
    crate::log_sync::wake_retry_now();
    Ok(BackupSnapshotPostReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        database_id,
        nonce,
    })
}

pub(super) fn cloud_wake(ctx: &AccessContext, host: &Host) -> Result<CloudWakeReply, Error> {
    require_owner(ctx, "cloud wake is owner-only")?;
    let restarting = host
        .cloud_sync
        .wake_or_restart_if_uncaptured(host, host.has_open_uncaptured_owned());
    crate::log_sync::wake_retry_now();
    Ok(CloudWakeReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        restarting,
    })
}

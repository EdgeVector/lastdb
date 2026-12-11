//! Owner-only backup snapshot, reclaim sweep, and cloud sync wake routes.

use fold_db::access::AccessContext;
use lastdb_api::{BackupSnapshotPostReply, BackupSnapshotRequest, CloudWakeReply};

use super::admin_routes::{require_empty_json_body, require_owner};
use super::reply::{render_typed, HostError};
use super::wire;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

/// `POST /api/backup/snapshot {"database": "personal"}` asks for a snapshot of the
/// personal database now, or of a shared database this node owns when `database` is
/// its id, and returns the nonce of the request. `GET` with that nonce (and the same
/// `database`, the personal database by default) reports whether it is done. With `"reclaim": true` the request is for a
/// sweep instead (`lastdb backup reclaim`): the relay drops every stored file that
/// the newest snapshot and the entries after it do not name. `GET` with
/// `reclaim=<nonce>` reports on that request.
pub(super) async fn backup_snapshot(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    if let Err(err) = require_owner(ctx, "backup snapshot is owner-only") {
        return render_typed::<BackupSnapshotPostReply>(Err(err), ctx);
    }
    if req.method == "GET" {
        let res = backup_snapshot_get(req, ctx, host);
        return render_typed(res, ctx);
    }
    let res = backup_snapshot_post(req, ctx, host).await;
    render_typed(res, ctx)
}

fn backup_snapshot_get(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<lastdb_api::BackupSnapshotGetReply, HostError> {
    let database = wire::query_value(&req.target, "database").filter(|d| !d.is_empty());
    if let Some(nonce) = wire::query_value(&req.target, "reclaim") {
        if nonce.is_empty() {
            return Err(HostError::new(
                400,
                "the reclaim query parameter is required",
            ));
        }
        return crate::log_sync::reclaim_status(
            host,
            database.as_deref(),
            &nonce,
            ctx.user_id.clone(),
        )
        .map_err(|e| HostError::new(503, e));
    }
    let nonce = wire::query_value(&req.target, "nonce").unwrap_or_default();
    if nonce.is_empty() {
        return Err(HostError::new(400, "the nonce query parameter is required"));
    }
    crate::log_sync::snapshot_status(host, database.as_deref(), &nonce, ctx.user_id.clone())
        .map_err(|e| HostError::new(503, e))
}

async fn backup_snapshot_post(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<BackupSnapshotPostReply, HostError> {
    let body: BackupSnapshotRequest = serde_json::from_slice(&req.body)
        .map_err(|e| HostError::new(400, format!("invalid /api/backup/snapshot body: {e}")))?;
    if body.reclaim && body.erase_old_backup {
        return Err(HostError::new(
            400,
            "erase_old_backup applies to a snapshot request, not to a sweep",
        ));
    }
    if body.erase_relay_copy {
        if body.reclaim || body.erase_old_backup {
            return Err(HostError::new(
                400,
                "erase_relay_copy is a request of its own: do not combine it with reclaim or erase_old_backup",
            ));
        }
        let database_id = crate::log_sync::erase_database_copy(host, body.database.as_deref())
            .await
            .map_err(|e| HostError::new(409, e))?;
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
        let status = match e.as_str() {
            crate::log_sync::SNAPSHOT_NOT_ADMITTED => 403,
            "database is not registered on this node" => 404,
            "invalid database identifier" => 400,
            _ => 503,
        };
        HostError::new(status, e)
    })?;
    crate::log_sync::wake_retry_now();
    Ok(BackupSnapshotPostReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        database_id,
        nonce,
    })
}

pub(super) fn cloud_wake(req: &UdsRequest, ctx: &AccessContext, host: &Host) -> UdsResponse {
    let res = (|| {
        require_owner(ctx, "cloud wake is owner-only")?;
        let msg = "invalid /api/cloud/wake body: expected an empty JSON object";
        require_empty_json_body(&req.body, msg)?;
        let restarting = host
            .cloud_sync
            .wake_or_restart_if_uncaptured(host, host.has_open_uncaptured_owned());
        crate::log_sync::wake_retry_now();
        Ok(CloudWakeReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            restarting,
        })
    })();
    render_typed(res, ctx)
}

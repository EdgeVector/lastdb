//! Owner-only backup snapshot, sweep, and cloud sync wake routes.

use fold_db::access::AccessContext;
use lastdb_api::{
    BackupSnapshotGetReply, BackupSnapshotPostReply, BackupSnapshotQuery, BackupSnapshotRequest,
    CloudWakeReply, Error,
};

use super::admin_routes::require_owner;
use super::reply::HostError;
use crate::host::Host;

const DIRECT_SYNC_SWEEP_UNSUPPORTED: &str = "Direct Sync automatically removes superseded snapshots after each new snapshot; manual relay sweeps do not apply.";
const DIRECT_SYNC_ERASE_OLD_BACKUP_UNSUPPORTED: &str = "Direct Sync does not support --erase-old-backup: there is no relay copy to erase, and superseded snapshots are removed automatically.";
const DIRECT_SYNC_ERASE_RELAY_COPY_UNSUPPORTED: &str = "Direct Sync has no relay copy to erase.";
const MOVED_TO_DIRECT_SNAPSHOT_WAIT: &str =
    "This home moved to Direct Sync; restart the daemon before requesting a snapshot.";

/// `POST /api/v2/backup/snapshot {"database": "personal"}` asks for a snapshot of the
/// personal database now, or of a shared database this node owns when `database` is
/// its id, and returns the nonce of the request. `GET` with that nonce (and the same
/// `database`, the personal database by default) reports whether it is done. With `"sweep": true` the request is for a
/// sweep instead (`lastdb cloud sweep`): the relay drops every stored file that
/// the newest snapshot and the entries after it do not name. `GET` with
/// `sweep=<nonce>` reports on that request.
pub(super) fn snapshot_status(
    query: BackupSnapshotQuery,
    ctx: &AccessContext,
    host: &Host,
) -> Result<BackupSnapshotGetReply, Error> {
    require_owner(ctx, "backup snapshot is owner-only")?;
    let database = query.database.filter(|d| !d.is_empty());
    if let Some(nonce) = query.sweep {
        if host.direct_r2 || host.moved_to_direct() {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                DIRECT_SYNC_SWEEP_UNSUPPORTED,
            )
            .into());
        }
        if nonce.is_empty() {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                "the sweep query parameter is required",
            )
            .into());
        }
        return crate::log_sync::sweep_status(host, database.as_deref(), &nonce)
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
    crate::log_sync::snapshot_status(host, database.as_deref(), &nonce)
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::Busy, e).into())
}

/// `POST /api/v2/backup/snapshot`.
pub(super) async fn snapshot_request(
    body: BackupSnapshotRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<BackupSnapshotPostReply, Error> {
    require_owner(ctx, "backup snapshot is owner-only")?;
    Ok(backup_snapshot_post(body, host).await?)
}

async fn backup_snapshot_post(
    body: BackupSnapshotRequest,
    host: &Host,
) -> Result<BackupSnapshotPostReply, HostError> {
    if !crate::cloud::sync_enabled(&host.home) {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "Cloud sync is off. Run 'lastdb cloud sync on' before requesting a snapshot or sweep.",
        ));
    }
    // A direct-R2 home takes a snapshot on request. It has no sweep and no relay copy.
    if host.direct_r2 || host.moved_to_direct() {
        if body.sweep {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                DIRECT_SYNC_SWEEP_UNSUPPORTED,
            ));
        }
        if body.erase_old_backup {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                DIRECT_SYNC_ERASE_OLD_BACKUP_UNSUPPORTED,
            ));
        }
        if body.erase_relay_copy {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                DIRECT_SYNC_ERASE_RELAY_COPY_UNSUPPORTED,
            ));
        }
        if host.moved_to_direct() {
            return Err(HostError::new(
                lastdb_api::ErrorCode::Busy,
                MOVED_TO_DIRECT_SNAPSHOT_WAIT,
            ));
        }
    }
    if body.sweep && body.erase_old_backup {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "erase_old_backup applies to a snapshot request, not to a sweep",
        ));
    }
    if body.erase_relay_copy {
        if body.sweep || body.erase_old_backup {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                "erase_relay_copy is a request of its own: do not combine it with sweep or erase_old_backup",
            ));
        }
        let database_id = crate::log_sync::erase_database_copy(host, body.database.as_deref())
            .await
            .map_err(|e| HostError::new(lastdb_api::ErrorCode::Conflict, e))?;
        return Ok(BackupSnapshotPostReply {
            database: database_id,
            nonce: String::new(),
        });
    }
    let asked = if body.sweep {
        crate::log_sync::request_sweep(host, body.database.as_deref())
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
        database: database_id,
        nonce,
    })
}

pub(super) fn cloud_wake(ctx: &AccessContext, host: &Host) -> Result<CloudWakeReply, Error> {
    require_owner(ctx, "cloud wake is owner-only")?;
    let restarting = host
        .cloud_sync
        .wake_or_restart_if_uncaptured(host, host.has_open_uncaptured_owned());
    crate::log_sync::wake_retry_now();
    Ok(CloudWakeReply { restarting })
}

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

/// `POST /api/v2/backup/snapshot {"database": "personal"}` asks for a snapshot of the
/// personal database now, or of a shared database this node owns when `database` is
/// its id, and returns the nonce of the request. `GET` with that nonce (and the same
/// `database`, the personal database by default) reports whether it is done. A sweep and the two
/// erase requests are refused: Direct Sync removes superseded snapshots itself and has no relay
/// copy.
pub(super) fn snapshot_status(
    query: BackupSnapshotQuery,
    ctx: &AccessContext,
    host: &Host,
) -> Result<BackupSnapshotGetReply, Error> {
    require_owner(ctx, "backup snapshot is owner-only")?;
    let database = query.database.filter(|d| !d.is_empty());
    if query.sweep.is_some() {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            DIRECT_SYNC_SWEEP_UNSUPPORTED,
        )
        .into());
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
    for (asked, refusal) in [
        (body.sweep, DIRECT_SYNC_SWEEP_UNSUPPORTED),
        (
            body.erase_old_backup,
            DIRECT_SYNC_ERASE_OLD_BACKUP_UNSUPPORTED,
        ),
        (
            body.erase_relay_copy,
            DIRECT_SYNC_ERASE_RELAY_COPY_UNSUPPORTED,
        ),
    ] {
        if asked {
            return Err(HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                refusal,
            ));
        }
    }
    let asked = crate::log_sync::request_snapshot(host, body.database.as_deref());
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

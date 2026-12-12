//! `GET /api/status`: the build, the sockets, cloud sync, the spool and the commit log of the
//! default database, and the databases of the node, as the contract's `StatusReply`.

use fold_db::access::AccessContext;
use lastdb_api::{
    BuildInfo, Error, NodeStatusBody, StatusBlockedUpload, StatusCatchUp, StatusCatchUpPhase,
    StatusCloudSync, StatusCloudSyncDatabase, StatusCloudUsage, StatusDatabaseRow,
    StatusDatabasesSummary, StatusDownloadSync, StatusReclaim, StatusRelay, StatusReply,
    StatusSnapshot, StatusSnapshotState, StatusUdsPool, StatusUnavailableDatabase,
    StatusUploadSync,
};

use crate::host::cloud_sync::types::{
    BlockedUploadStatus, CatchUpStatus, CloudSyncStatus, CloudUsage, DatabaseSyncStatus,
    ReclaimStatus, SnapshotState, SnapshotStatus,
};
use crate::host::databases::Unavailable;
use crate::host::Host;
use crate::lastdb_uds::UdsPoolSnapshot;

pub(super) fn status(ctx: &AccessContext, host: &Host) -> Result<StatusReply, Error> {
    let up = fold_db::clock::unix_secs().saturating_sub(host.process_start_ts);
    // `spool` and `commit_log` are the default database's. They are absent while it is
    // not open, and `databases` says why. `databases.all` has them for every open database.
    let captures_accepted = host
        .default_store()
        .is_ok_and(|store| store.db_ops().native_runtime().captures_accepted())
        && !host.has_open_uncaptured_owned();
    let mut cloud_sync = host.cloud_sync.snapshot(captures_accepted);
    crate::log_sync::usage::fill(&host.home, &host.spool_acked(), &mut cloud_sync);
    let (open, unavailable) = host.database_counts();
    host.cloud_sync.attach_maintenance(&mut cloud_sync);
    let rows = host.database_rows();
    let default_row = rows.iter().find_map(|row| match row {
        StatusDatabaseRow::Open(open) if open.default => Some(open),
        _ => None,
    });
    Ok(StatusReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        status: NodeStatusBody {
            build: BuildInfo {
                version: crate::version::build_version().to_owned(),
            },
            process_start_ts: host.process_start_ts,
            uptime_secs: up,
            uds: host.uds_workers.get().map(|pool| pool_row(pool.snapshot())),
            app_socket: host
                .app_uds_workers
                .get()
                .map(|pool| pool_row(pool.snapshot())),
            cloud_sync: cloud_sync_row(cloud_sync),
            spool: default_row.and_then(|row| row.spool.clone()),
            commit_log: default_row.and_then(|row| row.commit_log.clone()),
            databases: StatusDatabasesSummary {
                open,
                unavailable: unavailable.into_iter().map(unavailable_row).collect(),
                waiting: host
                    .waiting_databases()
                    .into_iter()
                    .map(unavailable_row)
                    .collect(),
                all: rows,
                registry_error: host.databases.listing_error().map(str::to_owned),
            },
        },
    })
}

fn pool_row(pool: UdsPoolSnapshot) -> StatusUdsPool {
    StatusUdsPool {
        workers: pool.workers as u64,
        queue_capacity: pool.queue_capacity as u64,
        in_flight: pool.in_flight as u64,
        submitted: pool.submitted,
        queue_full_rejects: pool.queue_full_rejects,
    }
}

fn unavailable_row(row: Unavailable) -> StatusUnavailableDatabase {
    StatusUnavailableDatabase {
        id: row.id,
        error: row.error,
    }
}

fn cloud_sync_row(status: CloudSyncStatus) -> StatusCloudSync {
    StatusCloudSync {
        connected: status.connected,
        environment: status.environment,
        captures_accepted: status.captures_accepted,
        payment_hold: status.payment_hold,
        last_error: status.last_error,
        databases: status
            .databases
            .into_iter()
            .map(|(id, database)| (id, database_row(database)))
            .collect(),
        snapshot: snapshot_row(status.snapshot),
        reclaim: reclaim_row(status.reclaim),
        relay: StatusRelay {
            revision: status.relay.revision.map(u64::from),
        },
    }
}

fn database_row(status: DatabaseSyncStatus) -> StatusCloudSyncDatabase {
    StatusCloudSyncDatabase {
        upload: StatusUploadSync {
            spool_head: status.upload.spool_head,
            spool_confirmed_through: status.upload.spool_confirmed_through,
            last_error: status.upload.last_error,
            oldest_blocked: status.upload.oldest_blocked.map(blocked_row),
        },
        download: StatusDownloadSync {
            applied_through: status.download.applied_through,
            last_error: status.download.last_error,
        },
        snapshot: status.snapshot.map(snapshot_row),
        cleanup: status.cleanup.map(reclaim_row),
        usage: status.usage.as_ref().map(usage_row),
        catch_up: status.catch_up.map(catch_up_row),
        last_turn_error: status.last_turn_error,
    }
}

fn blocked_row(blocked: BlockedUploadStatus) -> StatusBlockedUpload {
    StatusBlockedUpload {
        writer_seq: blocked.writer_seq,
        authored_at_ms: blocked.authored_at_ms,
        reason: blocked.reason,
    }
}

fn catch_up_row(catch_up: CatchUpStatus) -> StatusCatchUp {
    StatusCatchUp {
        phase: match catch_up.phase {
            "replacing" => StatusCatchUpPhase::Replacing,
            "applying" => StatusCatchUpPhase::Applying,
            _ => StatusCatchUpPhase::Behind,
        },
        own_through: catch_up.own_through,
        cause: catch_up.cause,
        relay_reached: catch_up.relay_reached,
    }
}

fn usage_row(usage: &CloudUsage) -> StatusCloudUsage {
    StatusCloudUsage {
        entries: usage.entries,
        entry_bytes: usage.entry_bytes,
        blobs: usage.blobs,
        blob_bytes: usage.blob_bytes,
        released_entries: usage.released_entries,
        released_bytes: usage.released_bytes,
        released_blobs: usage.released_blobs,
        released_blob_bytes: usage.released_blob_bytes,
        unconfirmed_blobs: usage.unconfirmed_blobs,
        unconfirmed_blob_bytes: usage.unconfirmed_blob_bytes,
        since_ms: usage.since_ms,
        complete: usage.complete,
    }
}

fn snapshot_row(snapshot: SnapshotStatus) -> StatusSnapshot {
    StatusSnapshot {
        state: match snapshot.state {
            SnapshotState::None => StatusSnapshotState::None,
            SnapshotState::InProgress => StatusSnapshotState::InProgress,
            SnapshotState::Published => StatusSnapshotState::Published,
            SnapshotState::Installed => StatusSnapshotState::Installed,
            SnapshotState::Blocked => StatusSnapshotState::Blocked,
        },
        taken_at_ms: snapshot.taken_at_ms,
        files: snapshot.files,
        bytes: snapshot.bytes,
        relay: snapshot.relay,
        manifest_sha256: snapshot.manifest_sha256,
        through_seq: snapshot.through_seq,
        snapshot_seq: snapshot.snapshot_seq,
        streams: snapshot.streams,
        message: snapshot.message,
    }
}

fn reclaim_row(reclaim: ReclaimStatus) -> StatusReclaim {
    StatusReclaim {
        swept_at_ms: reclaim.swept_at_ms,
        snapshot_seq: reclaim.snapshot_seq,
        snapshot_files: reclaim.snapshot_files,
        snapshot_bytes: reclaim.snapshot_bytes,
        snapshot_blobs: reclaim.snapshot_blobs,
        snapshot_blob_bytes: reclaim.snapshot_blob_bytes,
        manifest_bytes: reclaim.manifest_bytes,
        named_files: reclaim.named_files,
        named_bytes: reclaim.named_bytes,
        missing_files: reclaim.missing_files,
        entries: reclaim.entries,
        entry_bytes: reclaim.entry_bytes,
        cloud_files: reclaim.cloud_files,
        cloud_bytes: reclaim.cloud_bytes,
        dropped_files: reclaim.dropped_files,
        released_bytes: reclaim.released_bytes,
        message: reclaim.message,
    }
}

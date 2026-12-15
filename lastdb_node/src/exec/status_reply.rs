//! `GET /api/v1/status`: the build, the sockets, cloud sync, the spool and the commit log of the
//! default database, and the databases of the node, as the contract's `StatusReply`.

use fold_db::access::AccessContext;
use lastdb_api::{
    BuildInfo, Error, NodeStatusBody, StatusDatabaseRow, StatusDatabasesSummary, StatusReply,
    StatusUdsPool, StatusUnavailableDatabase,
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
            cloud_sync,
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

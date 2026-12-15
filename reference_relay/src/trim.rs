//! `log/trim`: drop the entries that a snapshot covers, on a personal or a shared database.
//!
//! Serializes trim calls through `AppState::trim_lock`, reads and verifies the named `snapshot`
//! entry, checks its manifest blob, rejects regressed `through` positions, holds the grant index
//! so no append lands during the call, and applies the per-stream trim plans. One owner
//! snapshot covers every writer's streams: its `through` names the members' proposal streams
//! beside the owner's. The birth stays; a dropped grant is kept apart for the grant index.
//! The answer always carries what the call dropped: a failure after entries went answers 200
//! with `done: false` and the counts so far.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::Json;
use mutation_log::{verify_named_snapshot, NodeKey, Operation, SnapshotBody};
use relay_protocol::{error_fields, trim_permits, LogTrim, LogTrimAnswer, TrimItem};

use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::{parse_verified, AppState};
use crate::segment::StoredLogItem;
use crate::store::{read_log_item, Store};
use crate::trim_plan::{apply, plan, TrimScope};

pub(crate) async fn log_trim(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<LogTrimAnswer>> {
    let req = parse_verified::<LogTrim>(&verified, &body)?;
    req.check()?;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    let _trim_guard = state.trim_lock.lock().await;
    let grants = state.grants.lock().await;
    gate::admit(&grants, &db, &verified.signer, Operation::Trim)?;
    let publisher = verified.signer;
    let writer = publisher.to_hex();
    let scope = TrimScope {
        store: &state.store,
        database_id: &req.database_id,
        writer: &writer,
    };
    let snap_floor = scope.floor(&req.stream);
    if req.seq <= snap_floor {
        let retained = scope
            .stream_dir(&req.stream)
            .join(format!("{}.json", snap_floor + 1));
        let item = read_log_item(&retained)
            .await
            .map_err(|_| ApiError::invalid(error_fields::KIND))?;
        let StoredLogItem::Entry(entry) = &item else {
            return Err(ApiError::forbidden(error_fields::NAMESPACE));
        };
        if !trim_permits(true, TrimItem::Entry(entry)) {
            return Err(ApiError::invalid(error_fields::KIND));
        }
        return Ok(Json(LogTrimAnswer {
            done: true,
            entries_deleted: 0,
            released_bytes: 0,
        }));
    }
    let named = SnapshotName {
        database_id: &req.database_id,
        stream: &req.stream,
        seq: req.seq,
    };
    let snapshot = snapshot_entry(scope.store, &named, &writer).await?;
    verify_manifest_blob(scope.store, &req.database_id, &snapshot).await?;
    check_through_monotonic(&scope, publisher, &req.stream, &snapshot)?;
    let older = req.seq - 1;
    let mut plans = Vec::with_capacity(snapshot.through.len() + 1);
    for pos in &snapshot.through {
        let id = pos.stream_id(publisher);
        let writer = id.node_key.to_hex();
        let stream = TrimScope {
            writer: &writer,
            ..scope
        };
        let device = id.device_id.to_hex();
        let hash = pos.entry_id.to_hex();
        plans.push(plan(&stream, &device, pos.seq, Some(&hash), false).await?);
    }
    plans.push(plan(&scope, &req.stream, older, None, true).await?);

    // What a call dropped is always in its answer. A failure after entries went answers with
    // the counts so far and `done: false`, and the caller calls again: a repeat is safe.
    let mut dropped = (0, 0);
    let mut done = true;
    for each in &plans {
        match apply(&scope, each, &mut dropped).await {
            Ok(()) => {}
            Err(error) if dropped == (0, 0) => return Err(error),
            Err(_) => {
                done = false;
                break;
            }
        }
    }
    drop(grants);
    Ok(Json(LogTrimAnswer {
        done,
        entries_deleted: dropped.0,
        released_bytes: dropped.1,
    }))
}

async fn verify_manifest_blob(
    store: &Store,
    database_id: &str,
    snapshot: &SnapshotBody,
) -> ApiResult<()> {
    let hex = snapshot.manifest_sha256.to_hex();
    let (bytes, _) = store
        .blob_meta(database_id, &hex)
        .await
        .map_err(|_| ApiError::not_found(error_fields::MANIFEST_SHA256))?;
    if bytes == snapshot.manifest_bytes {
        Ok(())
    } else {
        Err(ApiError::invalid(error_fields::MANIFEST_BYTES))
    }
}

fn check_through_monotonic(
    scope: &TrimScope<'_>,
    publisher: NodeKey,
    snapshot_device: &str,
    snapshot: &SnapshotBody,
) -> ApiResult<()> {
    let mut through = std::collections::BTreeMap::new();
    for pos in &snapshot.through {
        let id = pos.stream_id(publisher);
        let (writer, device) = (id.node_key.to_hex(), id.device_id.to_hex());
        if pos.seq == 0
            || (id.node_key == publisher && device == snapshot_device)
            || through.insert((writer, device), pos.seq).is_some()
        {
            return Err(ApiError::invalid(error_fields::THROUGH));
        }
    }
    for (writer, device) in scope.store.heads.stored_streams(scope.database_id) {
        if writer == scope.writer && device == snapshot_device {
            continue;
        }
        let floor = scope.store.heads.floor(scope.database_id, &writer, &device);
        if floor > through.get(&(writer, device)).copied().unwrap_or(0) {
            return Err(ApiError::invalid(error_fields::THROUGH));
        }
    }
    Ok(())
}

/// One entry of a snapshot stream, by its place.
pub(crate) struct SnapshotName<'a> {
    pub(crate) database_id: &'a str,
    pub(crate) stream: &'a str,
    pub(crate) seq: u64,
}

/// The stored `snapshot` entry that `req` names, after the check of its signature, its kind and
/// its place (`mutation_log::verify_named_snapshot`, the check the LastDB Cloud relay makes too).
pub(crate) async fn snapshot_entry(
    store: &Store,
    req: &SnapshotName<'_>,
    writer: &str,
) -> ApiResult<SnapshotBody> {
    let (entries, _) = store
        .read_entries(req.database_id, writer, req.stream, req.seq, 1)
        .await?;
    let item = entries
        .into_iter()
        .next()
        .ok_or_else(|| ApiError::not_found(error_fields::SEQ))?;
    let StoredLogItem::Entry(entry) = item else {
        return Err(ApiError::forbidden(error_fields::NAMESPACE));
    };
    let db = gate::parse_id(req.database_id, error_fields::KIND)?;
    let publisher = gate::parse_id(writer, error_fields::KIND)?;
    let device = gate::parse_id(req.stream, error_fields::KIND)?;
    verify_named_snapshot(&db, &publisher, &device, req.seq, &entry)
        .cloned()
        .map_err(ApiError::invalid)
}

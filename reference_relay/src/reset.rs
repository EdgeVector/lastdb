//! `database/reset`: the owner of a personal database erases everything this relay holds of
//! it, with no tombstone, so the next `creation` of the same id is a first creation.
//!
//! The permission and the fence are `relay_protocol::reset_permits`, which the LastDB Cloud relay
//! calls too. This file reads what the relay holds for it and erases in the order of the
//! contract: the blobs and their pending records, the entry files, the stream heads, and the
//! creation (this relay's owner record) last. It holds the trim, blob and grant locks for the
//! whole call, so no append, trim or drop lands between the fence and the erase, and one call
//! erases everything (`done: true`).

use std::path::Path;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::Json;
use relay_protocol::{
    error_fields, reset_permits, DatabaseReset, DatabaseResetAnswer, HeldHead, ResetPermit,
};
use tokio::fs;

use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::{parse_verified, AppState};

pub(crate) async fn database_reset(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<DatabaseResetAnswer>> {
    let req = parse_verified::<DatabaseReset>(&verified, &body)?;
    req.check()?;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    let caller = verified.signer.to_hex();
    let _trim_guard = state.trim_lock.lock().await;
    let _blob_guard = state.blob_lock.lock().await;
    let mut grants = state.grants.lock().await;
    let owner = grants.creation(&db).map(|creation| creation.owner.to_hex());
    let grants_to_others = grants.grants(&db).is_some_and(|folded| {
        folded.any_role().is_some() || folded.members().any(|(key, _)| key.to_hex() != caller)
    });
    let listed = state.store.heads.list(&req.database_id, None);
    let held: Vec<HeldHead<'_>> = listed
        .iter()
        .map(|head| HeldHead {
            signer: head.signer.as_deref().unwrap_or_default(),
            stream: &head.stream,
            seq: head.head_seq,
        })
        .collect();
    if reset_permits(&req, &caller, owner.as_deref(), &held, grants_to_others)?
        == ResetPermit::Nothing
    {
        return Ok(Json(DatabaseResetAnswer {
            done: true,
            ..DatabaseResetAnswer::default()
        }));
    }
    // The same grant lock serializes account commands with a migration reset.
    let path = state
        .store
        .root()
        .join("logs")
        .join(&req.database_id)
        .join("account.json");
    match fs::read(path).await {
        Ok(bytes) => {
            let row: relay_protocol::AccountDatabase = serde_json::from_slice(&bytes)
                .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
            if row.database_id != req.database_id
                || row.state != "active"
                || row.delete_after_ms != 0
            {
                return Err(ApiError::conflict("account.retirement"));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
    }
    let (mut blobs_deleted, mut released_bytes) = (0u64, 0u64);
    for (blob_id, _) in state.store.blobs_of(&req.database_id).await? {
        if let Some(bytes) = state.store.drop_blob(&req.database_id, &blob_id).await? {
            blobs_deleted += 1;
            released_bytes += bytes;
        }
    }
    remove_tree(&state.store.staging_dir(&req.database_id)).await?;
    remove_tree(&state.store.root.join("blobs").join(&req.database_id)).await?;
    let logs = state.store.root.join("logs").join(&req.database_id);
    let entries_deleted = count_files(&logs).await;
    remove_tree(&logs).await?;
    state.store.heads.forget(&req.database_id);
    grants.forget(&db);
    Ok(Json(DatabaseResetAnswer {
        done: true,
        entries_deleted,
        blobs_deleted,
        released_bytes,
    }))
}

async fn remove_tree(path: &Path) -> ApiResult<()> {
    match fs::remove_dir_all(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(ApiError::unavailable(error_fields::DATA_DIR)),
    }
}

/// The entry and segment files under `dir`, counted before they go.
async fn count_files(dir: &Path) -> u64 {
    let mut count = 0;
    let mut todo = vec![dir.to_path_buf()];
    while let Some(next) = todo.pop() {
        let Ok(mut entries) = fs::read_dir(&next).await else {
            continue;
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            match entry.file_type().await {
                Ok(kind) if kind.is_dir() => todo.push(entry.path()),
                Ok(_) => count += 1,
                Err(_) => {}
            }
        }
    }
    count
}

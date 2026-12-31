//! `attachment/list`: the committed attachments of a database.

use std::io::ErrorKind;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::Json;
use relay_protocol::{error_fields, AttachmentList, BlobListAnswer, BlobListed, LIST_PAGE};
use tokio::fs;

use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::{parse_verified, AppState};
use crate::store::{is_hex64, require_hex64, Store};

/// `attachment/list`: the committed blobs of a database, ascending by digest, for any node that may
/// read the database.
pub(crate) async fn blob_list(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<BlobListAnswer>> {
    let req = parse_verified::<AttachmentList>(&verified, &body)?;
    require_hex64(&req.database_id, error_fields::DATABASE_ID)?;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    state.check_read(&db, &verified.signer).await?;
    req.check()?;
    let mut listed = {
        let _blob_guard = state.blob_lock.lock().await;
        state.store.blobs_of(&req.database_id).await?
    };
    if let Some(after) = req.after.as_deref() {
        listed.retain(|(blob_id, _)| blob_id.as_str() > after);
    }
    let more = listed.len() > LIST_PAGE;
    listed.truncate(LIST_PAGE);
    let next = listed.last().filter(|_| more).map(|(last, _)| last.clone());
    let blobs = listed
        .into_iter()
        .map(|(blob_id, bytes)| BlobListed { blob_id, bytes })
        .collect();
    Ok(Json(BlobListAnswer { blobs, next }))
}

impl Store {
    /// Every committed blob of `database_id` with its length, ascending by digest.
    pub(crate) async fn blobs_of(&self, database_id: &str) -> ApiResult<Vec<(String, u64)>> {
        let mut rd = match fs::read_dir(self.root.join("blobs").join(database_id)).await {
            Ok(rd) => rd,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
        };
        let mut found = Vec::new();
        while let Some(ent) = rd
            .next_entry()
            .await
            .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?
        {
            let name = ent.file_name().to_string_lossy().into_owned();
            if !is_hex64(&name) {
                continue;
            }
            match fs::metadata(self.blob_path(&name)).await {
                Ok(meta) if meta.len() > 0 => found.push((name, meta.len())),
                _ => {
                    let _ = fs::remove_file(ent.path()).await;
                }
            }
        }
        found.sort();
        Ok(found)
    }

    /// Remove every pending record of `blob_id`: the claims that `blob.put` begin recorded and
    /// the uploads that were not committed. An upload that is still arriving keeps its part file.
    pub(crate) async fn clear_pending(&self, database_id: &str, blob_id: &str) {
        let Ok(mut rd) = fs::read_dir(self.staging_dir(database_id)).await else {
            return;
        };
        let prefix = format!("{blob_id}-");
        while let Ok(Some(ent)) = rd.next_entry().await {
            let name = ent.file_name().to_string_lossy().into_owned();
            if name.starts_with(&prefix) && !name.contains(".part.") {
                let _ = fs::remove_file(ent.path()).await;
            }
        }
    }
}

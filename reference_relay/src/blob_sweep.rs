//! `blob/list` and `blob/drop`: what the relay holds of a database, and the drop of what the
//! owner says nothing names.
//!
//! The relay reads no manifest and no file. It lists the committed blobs of a database, and it
//! drops only the digests the owner names, and only while the streams the owner saw are
//! as it saw them. A drop is one step for the appends: `log/append` holds the grant index for its
//! whole call, and so does the drop while it compares the heads and removes the blobs, so an
//! entry is appended before the drop (a head moved, nothing is dropped) or after it.

use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::response::{IntoResponse, Response};
use axum::Json;
use mutation_log::{DatabaseId, Operation, SignedEntry};
use relay_protocol::{
    error_fields, BlobDrop, BlobDropAnswer, BlobDropRequest, BlobList, BlobListAnswer, BlobListed,
    StreamPosition, LIST_PAGE,
};
use tokio::fs;

use crate::auth::Caller;
use crate::blob_staging;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::handlers::{parse_verified, AppState};
use crate::heads::HeadToken;
use crate::store::{is_hex64, require_hex64, EntryKey, Store};
use crate::trim::{snapshot_entry, SnapshotName};

/// `blob/list`: the committed blobs of a database, ascending by digest, for any node that may
/// read the database.
pub(crate) async fn blob_list(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<BlobListAnswer>> {
    let req = parse_verified::<BlobList>(&verified, &body)?;
    require_hex64(&req.database_id, error_fields::DATABASE_ID)?;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    state.check_read(&db, &verified.signer).await?;
    req.check()?;
    let mut listed = {
        let _blob_guard = state.blob_lock.lock().await;
        blob_staging::drain_replaced(&state, &req.database_id).await?;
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

/// `blob/drop`: the owner of a database, personal or shared, drops the blobs it names, on the condition
/// that the head of its snapshot stream and every head it lists are still what it saw.
///
/// The form of the request and the streams it is conditional on are the rules of
/// `relay_protocol` (`BlobDropRequest::check` and `fenced_for`), which the LastDB Cloud relay calls too:
/// the snapshot stream, each listed stream of the owner, and — when any `write` grant exists —
/// each listed member stream by contiguous head.
///
/// The order is the order of the LastDB Cloud relay. (1) Read the head of the snapshot stream and of
/// each fenced stream once: no head, or another head than named, is 409 `heads`. (2) A owner
/// stream that holds an entry above its head is 409 `heads` too, because such an entry may name a
/// file and the reader of the stream cannot see it. So is an unnamed owner stream (including
/// seq 0 with pending gapped entries) or an unnamed member stream with `head_seq > 0` when write
/// grants exist (field `heads`). (3) In one step, every head is still as read (sequence, plus the
/// beyond-gap count for owner streams), each blob the database holds goes with its pending
/// record, and a digest it does not hold is counted as absent and its pending record is left alone.
/// Here the step is one because `log/append` holds the grant index for its whole call, and so does
/// this call from (1) on.
pub(crate) async fn blob_drop(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    body: Bytes,
) -> Result<Response, ApiError> {
    if let Some(staged) = blob_staging::try_mark_retire(&state, &verified, &body).await {
        return staged;
    }
    let req = parse_verified::<BlobDrop>(&verified, &body)?;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    let writer = verified.signer.to_hex();
    // The form of the request and the streams it is conditional on are the protocol's rules.
    req.check(&writer)?;
    // Not beside a trim, and not beside a commit of a blob.
    let _trim_guard = state.trim_lock.lock().await;
    let _blob_guard = state.blob_lock.lock().await;
    let grants = state.grants.lock().await;
    gate::admit(&grants, &db, &verified.signer, Operation::BlobDrop)?;
    let fence_members = grants.grants(&db).is_some_and(|grants| {
        grants.has_writer()
            || (state.hosted_log_put
                && grants
                    .members()
                    .any(|(_, role)| matches!(role, mutation_log::Role::Submit)))
    });
    let tokens = collect_fence_tokens(&state.store, &req, &writer, fence_members)?;
    let snapshot = snapshot_entry(
        &state.store,
        &SnapshotName {
            database_id: &req.database_id,
            stream: &req.snapshot.stream,
            seq: req.snapshot.seq,
        },
        &writer,
    )
    .await
    .map_err(|_| ApiError::invalid(error_fields::SNAPSHOT))?;
    if req.blob_id.contains(&snapshot.manifest_blob_id.to_hex()) {
        return Err(ApiError::invalid(error_fields::BLOB_ID));
    }
    for (at, field, token) in tokens {
        let current = state
            .store
            .heads
            .token(&req.database_id, at.signer_or(&writer), &at.stream);
        if current != Some(token) {
            return Err(ApiError::heads_moved(field));
        }
    }
    let (mut dropped, mut released, mut absent) = (0u64, 0u64, 0u64);
    for digest in &req.blob_id {
        if blob_staging::is_marked(&state, &req.database_id, digest).await? {
            absent += 1;
            continue;
        }
        match state.store.drop_blob(&req.database_id, digest).await? {
            Some(bytes) => {
                dropped += 1;
                released += bytes;
            }
            None => absent += 1,
        }
    }
    Ok(Json(BlobDropAnswer {
        dropped,
        released_bytes: released,
        absent,
    })
    .into_response())
}

pub(crate) fn collect_fence_tokens<'a>(
    store: &Store,
    req: &'a BlobDropRequest,
    writer: &str,
    fence_members: bool,
) -> ApiResult<Vec<(&'a StreamPosition, &'static str, HeadToken)>> {
    let mut tokens = Vec::with_capacity(req.heads.len() + 1);
    for (at, field) in req.fenced_for(writer, fence_members) {
        let is_owner_stream = at.signer_or(writer) == writer;
        let token = store
            .heads
            .token(&req.database_id, at.signer_or(writer), &at.stream)
            .filter(|token| token.seq == at.seq && (!is_owner_stream || !token.beyond))
            .ok_or_else(|| ApiError::heads_moved(field))?;
        tokens.push((at, field, token));
    }
    // Owner streams include gapped/seq-0 streams so a concurrent owner device cannot race
    // blob cleanup. When write grants exist, member streams fence only contiguous heads
    // (`head_seq > 0`), so a single out-of-order or gapped member stream cannot DoS sweep.
    let unnamed = store
        .heads
        .stored_streams(&req.database_id)
        .iter()
        .any(|(key, device)| {
            let fenced = *key == writer
                || (fence_members
                    && store
                        .heads
                        .head_seq(&req.database_id, key, device)
                        .is_some());
            fenced
                && tokens
                    .iter()
                    .all(|(at, _, _)| at.signer_or(writer) != key || at.stream != *device)
        });
    if unnamed {
        return Err(ApiError::heads_moved(error_fields::HEADS));
    }
    Ok(tokens)
}

/// Require each new `data` entry's file blob to be committed on the relay before accepting the
/// batch, and revalidate any pending beyond-gap entries that this batch makes contiguous (since
/// `blob.drop` does not fence beyond-gap member entries). Entries already stored or at/below the
/// stream's trimmed floor skip the incoming check so post-trim duplicate retries succeed without
/// re-uploading dropped blobs.
pub(crate) async fn check_record_files(
    store: &Store,
    db: &DatabaseId,
    database_id: &str,
    entries: &[SignedEntry],
) -> ApiResult<()> {
    let mut touched: BTreeMap<(String, String), BTreeSet<u64>> = BTreeMap::new();
    for entry in entries {
        let header = entry.header();
        touched
            .entry((header.signer.to_hex(), header.stream.to_hex()))
            .or_default()
            .insert(header.seq);
        let SignedEntry::Data { body, .. } = entry else {
            continue;
        };
        if header.database_id != *db {
            return Err(ApiError::invalid(error_fields::ENTRIES_DATABASE_ID));
        }
        let Some(file) = &body.file else {
            continue;
        };
        if entry_already_held(store, database_id, entry).await {
            continue;
        }
        if !store.record_file_exists(database_id, &file.to_hex()).await {
            return Err(ApiError::not_found(error_fields::ENTRIES_FILE));
        }
    }
    for ((signer, stream), batch_seqs) in touched {
        check_joined_pending_files(store, database_id, &signer, &stream, &batch_seqs).await?;
    }
    Ok(())
}

async fn entry_already_held(store: &Store, database_id: &str, entry: &SignedEntry) -> bool {
    let header = entry.header();
    let signer = header.signer.to_hex();
    let stream = header.stream.to_hex();
    let seq = header.seq;
    if seq <= store.heads.floor(database_id, &signer, &stream) {
        return true;
    }
    if store
        .heads
        .head_seq(database_id, &signer, &stream)
        .is_some_and(|head| seq <= head)
    {
        return true;
    }
    let path = store.entry_path(&EntryKey {
        database_id: database_id.to_owned(),
        signer,
        stream,
        seq,
    });
    fs::metadata(&path).await.is_ok()
}

/// Revalidate file blobs of any stored beyond-gap entries that `batch_seqs` would join into the
/// stream's contiguous head. Because `blob.drop` does not fence beyond-gap member entries, a
/// sweep may drop a pending entry's blob while it sits behind a gap; filling the gap must not
/// expose that entry while its blob is missing.
async fn check_joined_pending_files(
    store: &Store,
    database_id: &str,
    signer: &str,
    stream: &str,
    batch_seqs: &BTreeSet<u64>,
) -> ApiResult<()> {
    let token = store.heads.token(database_id, signer, stream);
    if token.is_some_and(|token| !token.beyond) {
        return Ok(());
    }
    let mut seq = token.map_or(0, |token| token.seq) + 1;
    loop {
        let path = store.entry_path(&EntryKey {
            database_id: database_id.to_owned(),
            signer: signer.to_owned(),
            stream: stream.to_owned(),
            seq,
        });
        match fs::read(&path).await {
            Ok(bytes) => {
                if let Some(SignedEntry::Data { body, .. }) = crate::segment::stored_entry(&bytes) {
                    if let Some(file) = body.file {
                        if !store.record_file_exists(database_id, &file.to_hex()).await {
                            return Err(ApiError::not_found(error_fields::ENTRIES_FILE));
                        }
                    }
                }
                seq += 1;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                if batch_seqs.contains(&seq) {
                    seq += 1;
                } else {
                    return Ok(());
                }
            }
            Err(_) => return Err(ApiError::unavailable(error_fields::DATA_DIR)),
        }
    }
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

    /// Drop the blob `blob_id` of `database_id`: its ownership, its pending records, and the
    /// stored bytes unless another database owns the same digest. Returns its length, or `None`
    /// when the database does not hold it.
    pub(crate) async fn drop_blob(
        &self,
        database_id: &str,
        blob_id: &str,
    ) -> ApiResult<Option<u64>> {
        let marker = self.db_blob_marker(database_id, blob_id);
        if fs::metadata(&marker).await.is_err() {
            return Ok(None);
        }
        let object = self.blob_path(blob_id);
        let bytes = fs::metadata(&object).await.map_or(0, |meta| meta.len());
        fs::remove_file(&marker)
            .await
            .map_err(|_| ApiError::unavailable(error_fields::DATA_DIR))?;
        self.clear_pending(database_id, blob_id).await;
        if !self.owned_elsewhere(blob_id).await {
            // The blob is no longer owned, so it is no longer counted, whatever the delete says.
            if let Err(error) = fs::remove_file(&object).await {
                eprintln!("reference_relay: the blob {blob_id} could not be deleted: {error}");
            }
        }
        Ok(Some(bytes))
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

    /// True when a database still owns the digest `blob_id`.
    async fn owned_elsewhere(&self, blob_id: &str) -> bool {
        let Ok(mut rd) = fs::read_dir(self.root.join("blobs")).await else {
            return false;
        };
        while let Ok(Some(ent)) = rd.next_entry().await {
            let is_dir = ent.file_type().await.is_ok_and(|kind| kind.is_dir());
            if is_dir && fs::metadata(ent.path().join(blob_id)).await.is_ok() {
                return true;
            }
        }
        false
    }
}

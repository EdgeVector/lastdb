//! `cloud-log/put`: give a node an upload URL for one object, or confirm the object it sent.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::Json;
use cloud_log_storage::{
    directory::{Announcement, AnnouncementKind},
    BundleIndex, CloudLogAnswer, CloudLogPut, ObjectKey, StreamEnd, WriteBegin, WriteBeginAnswer,
    WriteCondition, WriteReceipt, WriteTarget, PREFIX_ROTATED_FIELD,
};
use mutation_log::Operation;
use relay_protocol::{checksum_sha256_header, error_fields, Upload, CHECKSUM_SHA256_HEADER};

use super::disk::{Database, Lease};
use super::{access, publish, Access};
use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::handlers::AppState;
use crate::presign;
use crate::store::now_ms;

/// The longest sealed log file a reader accepts: one segment and its seal.
const MAX_FILE_BYTES: u64 = relay_protocol::MAX_SEGMENT_BYTES + 64;

fn bad_target(_: String) -> ApiError {
    ApiError::invalid("direct_r2.target")
}

/// The one route has three bodies: an inventory announcement, an object of Direct Sync, and an
/// upload of the older sync.
pub(super) async fn put(
    State(state): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    if let Ok(event) = serde_json::from_slice::<Announcement>(&body) {
        let _turn = state.cloud_log.lock.lock().await;
        let receipt = publish::inventory(&state, &caller, &event).await?;
        return Ok(Json(CloudLogAnswer::Committed { receipt }).into_response());
    }
    if let Ok(put) = serde_json::from_slice::<CloudLogPut>(&body) {
        let _turn = state.cloud_log.lock.lock().await;
        let answer = object(&state, &caller, &headers, put).await?;
        return Ok(Json(answer).into_response());
    }
    let answer = crate::blob_api::log_put(State(state), Extension(caller), headers, body).await?;
    Ok(answer.into_response())
}

async fn object(
    state: &AppState,
    caller: &Caller,
    headers: &HeaderMap,
    put: CloudLogPut,
) -> ApiResult<CloudLogAnswer> {
    let key = put.validate(&caller.database_id).map_err(bad_target)?;
    let largest = if put.target.is_bundle_file() {
        Some(MAX_FILE_BYTES)
    } else {
        state.max_blob_bytes
    };
    if largest.is_some_and(|largest| put.bytes > largest) {
        return Err(ApiError::invalid(error_fields::BYTES));
    }
    let drops = put.drops;
    let request = WriteBegin {
        owner_locator: put.owner_locator,
        prefix: put.prefix,
        target: put.target,
        upload_id: put.upload_id,
        bytes: put.bytes,
        blob_id: put.blob_id,
        condition: WriteCondition::CreateOnly,
        grant_registration: put.grant_registration,
    };
    let access = admit(state, caller, &request).await?;
    let row = state.cloud_log.database(&caller.database_id).await?;
    check_prefix(&row, &access, &request)?;
    follows_own_file(state, caller, &request).await?;

    let held = state
        .cloud_log
        .lease(&caller.database_id, key.as_str())
        .await?;
    let lease = match held {
        Some(lease) if lease.request == request => lease,
        Some(lease) => return reuse(&lease, &request),
        None => {
            let lease = Lease {
                request,
                writer: Some(caller.signer.to_hex()),
                receipt: None,
            };
            state
                .cloud_log
                .save_lease(&caller.database_id, key.as_str(), &lease)
                .await?;
            lease
        }
    };
    if let Some(receipt) = lease.receipt {
        return Ok(CloudLogAnswer::Committed { receipt });
    }
    match state.cloud_log.object_bytes(key.as_str()).await? {
        Some(_) => settle(state, caller, &access, &key, lease, drops).await,
        None => offer(state, headers, &key, &lease.request).await,
    }
}

/// Another request for a key that is taken. Only a confirmed log file answers it.
fn reuse(held: &Lease, request: &WriteBegin) -> ApiResult<CloudLogAnswer> {
    let answer = held
        .receipt
        .as_ref()
        .and_then(|receipt| request.settled_bundle(&held.request, receipt));
    match answer {
        Some(WriteBeginAnswer::Committed { receipt }) => Ok(CloudLogAnswer::Committed { receipt }),
        Some(WriteBeginAnswer::BundleConflict) => Ok(CloudLogAnswer::BundleConflict),
        Some(WriteBeginAnswer::Upload { .. }) | None => Err(ApiError::conflict("direct_r2.lease")),
    }
}

/// A member adds files to its own stream and registers that stream. The rest is the owner's.
async fn admit(state: &AppState, caller: &Caller, request: &WriteBegin) -> ApiResult<Access> {
    let member_may = matches!(
        &request.target,
        WriteTarget::Bundle { .. }
            | WriteTarget::Evidence {
                fact: AnnouncementKind::Register { .. },
                ..
            }
    );
    let asked = |operation| {
        access(
            state,
            &caller.database_id,
            &caller.signer,
            &request.owner_locator,
            operation,
        )
    };
    let access = if member_may {
        // A member either proposes or writes, and each grant gives only its own.
        match asked(Operation::Propose).await {
            Ok(access) => access,
            Err(_) => asked(Operation::WriteDirect).await?,
        }
    } else {
        asked(Operation::BlobPut).await?
    };
    if !access.is_owner && !member_may {
        return Err(super::denied());
    }
    // A grant is indexed as the owner's own, and a log file never carries one.
    if request.grant_registration.is_some() && (!access.is_owner || request.target.is_bundle_file())
    {
        return Err(ApiError::forbidden("direct_r2.grant"));
    }
    Ok(access)
}

/// Objects go to the prefix in use. The owner may also prepare a snapshot under a new one.
fn check_prefix(row: &Database, access: &Access, request: &WriteBegin) -> ApiResult<()> {
    let prepares = access.is_owner && request.prefix.is_some() && !request.target.is_bundle_file();
    if request.prefix == row.prefix || prepares {
        Ok(())
    } else {
        Err(ApiError::conflict(PREFIX_ROTATED_FIELD))
    }
}

/// The streams of all writers lie side by side, so a file must follow one of the same writer.
async fn follows_own_file(
    state: &AppState,
    caller: &Caller,
    request: &WriteBegin,
) -> ApiResult<()> {
    let mut before = request.target.clone();
    let WriteTarget::Bundle { bundle_index, .. } = &mut before else {
        return Ok(());
    };
    let Some(index) = BundleIndex::new(bundle_index.get() - 1) else {
        return Ok(());
    };
    *bundle_index = index;
    let key = before
        .key_at(&request.owner_locator, request.prefix.as_deref())
        .map_err(bad_target)?;
    let held = state
        .cloud_log
        .lease(&caller.database_id, key.as_str())
        .await?;
    if held.is_some_and(|lease| lease.writer == Some(caller.signer.to_hex())) {
        Ok(())
    } else {
        Err(ApiError::forbidden("direct_r2.stream"))
    }
}

/// The object arrived: do what follows from it, then confirm it.
async fn settle(
    state: &AppState,
    caller: &Caller,
    access: &Access,
    key: &ObjectKey,
    mut lease: Lease,
    drops: Option<u64>,
) -> ApiResult<CloudLogAnswer> {
    publish::evidence(state, access, key, &lease.request, drops).await?;
    // The upload is signed for exactly these bytes, so the stored object is the one asked for.
    let receipt = WriteReceipt {
        bytes: lease.request.bytes,
        blob_id: lease.request.blob_id.clone(),
        etag: format!("\"{}\"", lease.request.blob_id),
    };
    lease.receipt = Some(receipt.clone());
    state
        .cloud_log
        .save_lease(&caller.database_id, key.as_str(), &lease)
        .await?;
    Ok(CloudLogAnswer::Committed { receipt })
}

async fn offer(
    state: &AppState,
    headers: &HeaderMap,
    key: &ObjectKey,
    request: &WriteBegin,
) -> ApiResult<CloudLogAnswer> {
    // Before the URL leaves, so the end file is never behind a stored log file.
    if let (WriteTarget::Bundle { bundle_index, .. }, Some(end)) =
        (&request.target, key.stream_end())
    {
        let last = *bundle_index;
        state
            .cloud_log
            .change_stream_end(end.as_str(), |held| match held {
                Some(held) if held.last_bundle_index.get() >= last.get() => None,
                held => Some(StreamEnd {
                    last_bundle_index: last,
                    moved: held.is_some_and(|held| held.moved),
                }),
            })
            .await?;
    }
    let checksum = checksum_sha256_header(&request.blob_id)
        .ok_or_else(|| ApiError::invalid(error_fields::BLOB_ID))?;
    let (url, expires_at_ms) = presign::make_object_url(
        &presign::blob_origin(state.listen_addr, headers),
        &state.secret,
        key.as_str(),
        &presign::object_claim(request.bytes, &checksum),
        now_ms(),
    );
    let headers = BTreeMap::from([
        ("content-length".to_owned(), request.bytes.to_string()),
        ("if-none-match".to_owned(), "*".to_owned()),
        (CHECKSUM_SHA256_HEADER.to_owned(), checksum),
    ]);
    Ok(CloudLogAnswer::Upload {
        upload: Upload {
            url,
            headers,
            expires_at_ms,
        },
    })
}

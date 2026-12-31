//! Relay HTTP handlers. Each authenticated call is gated by the grant index in `gate.rs`.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::Json;
use mutation_log::{DatabaseId, NodeKey, Operation, SignedEntry};
use relay_protocol::{
    database_version, error_fields, AppendBody, DatabaseVersion, Endpoint, LogAppend,
    LogAppendAnswer, LogChanged, LogChangedAnswer, LogReadAnswer, LogReadRequest, LogStreams,
    LogStreamsAnswer, ReadItem,
};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::Mutex;

use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::grant_index::{Creation, GrantIndex};
use crate::request_log::EntriesReturned;
use crate::segment_api::{append_segment, entries_held, read_items};
use crate::store::{now_ms, require_hex64, Store};
use crate::store_read::{read_position, ReadPosition};

/// Shared process state.
pub(crate) struct AppState {
    pub(crate) store: Store,
    /// The databases and objects of Direct Sync.
    pub(crate) cloud_log: crate::cloud_log::CloudLog,
    pub(crate) listen_addr: std::net::SocketAddr,
    pub(crate) secret: Vec<u8>,
    pub(crate) grants: Mutex<GrantIndex>,
    pub(crate) trim_lock: Mutex<()>,
    /// A commit of a blob and a drop of blobs do not run beside each other.
    pub(crate) blob_lock: Mutex<()>,
    /// Mailbox objects by address, for this process only (`mailbox`).
    pub(crate) mailbox: Mutex<std::collections::HashMap<String, axum::body::Bytes>>,
    /// The largest blob a `blob.put` begin may declare. `None` sets no limit.
    pub(crate) max_blob_bytes: Option<u64>,
    /// Proof only: read an upload body at most this many bytes a second.
    pub(crate) upload_bytes_per_second: Option<u64>,
    /// Proof only: `upload_bytes_per_second` applies to this many large uploads, the first ones;
    /// later ones are not slowed. `None` slows every one.
    pub(crate) upload_slow_connections: Option<u64>,
    /// Proof only: the large uploads counted against `upload_slow_connections`.
    pub(crate) uploads_seen: std::sync::atomic::AtomicU64,
    /// Proof only: after this many bytes of an upload body, stop reading it.
    pub(crate) upload_stall_after: Option<u64>,
    /// Proof only: `close-once` drops the connection of the first large upload after part of its
    /// body; `400` answers every large upload with HTTP 400.
    pub(crate) upload_fault: Option<String>,
    pub(crate) upload_fault_done: std::sync::atomic::AtomicBool,
    /// Proof only: send a large download at most this many bytes a second.
    pub(crate) download_bytes_per_second: Option<u64>,
    /// Proof only: `download_bytes_per_second` applies to this many large downloads, the first
    /// ones; later ones are not slowed. `None` slows every one.
    pub(crate) download_slow_connections: Option<u64>,
    /// Proof only: the large downloads counted against `download_slow_connections`.
    pub(crate) downloads_seen: std::sync::atomic::AtomicU64,
    /// Proof only: answer a `Range` request with HTTP 200 and the whole file.
    pub(crate) download_ignore_range: bool,
    /// Proof only: match hosted relay behavior for submit-only `blob.drop` member fencing.
    pub(crate) hosted_log_put: bool,
    /// Proof only: accept snapshot staging purpose header and mark-retire envelope.
    pub(crate) snapshot_staging: bool,
}

impl AppState {
    pub(crate) async fn check_read(&self, db: &DatabaseId, caller: &NodeKey) -> ApiResult<()> {
        let grants = self.grants.lock().await;
        gate::admit(&grants, db, caller, Operation::Read)
    }

    pub(crate) async fn check_blob_put(&self, db: &DatabaseId, caller: &NodeKey) -> ApiResult<()> {
        let grants = self.grants.lock().await;
        gate::admit(&grants, db, caller, Operation::BlobPut)
    }

    /// Admit `/relay/v5/log/put`: owner and `write` members get full recovery uploads (`false`);
    /// `submit`-only members may stage and commit proposal segments only (`true`).
    pub(crate) async fn check_log_put(&self, db: &DatabaseId, caller: &NodeKey) -> ApiResult<bool> {
        let grants = self.grants.lock().await;
        if gate::admit(&grants, db, caller, Operation::BlobPut).is_ok() {
            return Ok(false);
        }
        gate::admit(&grants, db, caller, Operation::Propose)?;
        Ok(true)
    }
}

pub(crate) async fn log_append(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<LogAppendAnswer>> {
    let req = parse_verified::<LogAppend>(&verified, &body)?;
    require_hex64(req.database_id(), error_fields::DATABASE_ID)?;
    let caller = verified.signer;
    let db = gate::parse_id(req.database_id(), error_fields::DATABASE_ID)?;
    let entries = match req.body() {
        AppendBody::Entries(entries) => entries,
        AppendBody::Segment(segment) => {
            return append_segment(&state, &db, &caller, segment).await;
        }
    };
    let mut grants = state.grants.lock().await;
    let plan = gate::authorize_append(&grants, &db, &caller, entries)?;
    let creation = grants.creation(&db).or(plan.creation());
    check_member_time(creation, &caller, entries)?;
    crate::blob_sweep::check_record_files(&state.store, &db, req.database_id(), entries).await?;
    let (stored, duplicate) = state
        .store
        .append_entries(req.database_id(), entries)
        .await?;
    plan.commit(&mut grants, db);
    Ok(Json(LogAppendAnswer {
        stored: u64::from(stored),
        duplicate,
    }))
}

/// Reject future-dated member entries outside the protocol's clock allowance.
pub(crate) fn check_member_time(
    creation: Option<Creation>,
    caller: &NodeKey,
    entries: &[SignedEntry],
) -> ApiResult<()> {
    if creation.is_none_or(|creation| creation.owner == *caller) {
        return Ok(());
    }
    let now = now_ms();
    if entries
        .iter()
        .any(|entry| !relay_protocol::member_time_allowed(entry, now))
    {
        return Err(ApiError::invalid(error_fields::ENTRIES_TIME));
    }
    Ok(())
}

pub(crate) async fn log_read(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    let req = parse_log_read(&body)?;
    verified.check_database(&req.database_id)?;
    req.check_form()?;
    let caller = verified.signer;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    let position = read_position(&req)?;
    let all_devices = matches!(&position, ReadPosition::Writer { .. });
    state.check_read(&db, &caller).await?;
    let limit = req.check_limit()?;
    let (stored, cursor) = match position {
        ReadPosition::Device {
            signer,
            stream,
            from_seq,
        } => {
            state
                .store
                .read_entries(&req.database_id, &signer, &stream, from_seq, limit)
                .await?
        }
        ReadPosition::Writer {
            signer,
            from_device,
            from_seq,
        } => {
            state
                .store
                .read_writer_entries(
                    &req.database_id,
                    &signer,
                    from_device.as_deref(),
                    from_seq,
                    limit,
                )
                .await?
        }
    };
    let prefix = if all_devices { "w:" } else { "d:" };
    let items = read_items(
        &state,
        &crate::presign::blob_origin(state.listen_addr, &headers),
        &req.database_id,
        stored,
    )?;
    let (entries, cursor) = fit_response(items, cursor, prefix)?;
    // The request log counts entries, so a segment counts the entries it holds.
    let returned = EntriesReturned(entries_held(&entries));
    let answer = LogReadAnswer { entries, cursor };
    if json_bytes(&answer)? > crate::PLATFORM_PAYLOAD_MAX_BYTES {
        return Err(ApiError::batch_too_large(error_fields::ENTRIES));
    }
    let mut response = Json(answer).into_response();
    response.extensions_mut().insert(returned);
    Ok(response)
}

/// `log/streams`: the device streams of one writer and how far each reaches.
///
/// This is a read of every device of `signer`, so it is gated by exactly the
/// check that gates an all-devices `log/read`. The answer comes from the heads
/// the store keeps in memory; no entry file is read.
pub(crate) async fn log_streams(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<LogStreamsAnswer>> {
    let req = parse_verified::<LogStreams>(&verified, &body)?;
    req.check()?;
    let caller = verified.signer;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    let streams = if let Some(writer) = req.signer.as_deref() {
        state.check_read(&db, &caller).await?;
        state.store.list_streams(&req.database_id, writer)
    } else {
        let grants = state.grants.lock().await;
        gate::admit(&grants, &db, &caller, Operation::ListStreams)?;
        state.store.heads.list(&req.database_id, None)
    };
    Ok(Json(LogStreamsAnswer { streams }))
}

/// `database.named`: whether the caller is the owner or holds a grant of its own.
/// Stream heads are not read.
pub(crate) async fn database_named(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<relay_protocol::NamedMemberAnswer>> {
    let req = parse_verified::<relay_protocol::DatabaseNamed>(&verified, &body)?;
    let caller = verified.signer;
    let db = gate::parse_id(&req.database_id, error_fields::DATABASE_ID)?;
    state.check_read(&db, &caller).await?;
    let grants = state.grants.lock().await;
    let owner = grants.creation(&db).map(|creation| creation.owner);
    let named = owner == Some(caller)
        || grants
            .grants(&db)
            .is_some_and(|state| state.role_at(&caller, crate::store::now_ms()).is_some());
    if !named {
        return Err(crate::error::ApiError::forbidden(error_fields::ROLE));
    }
    Ok(Json(relay_protocol::NamedMemberAnswer { named: true }))
}

/// `log.changed`: the version of each named database the caller may read. A database the
/// caller may not read, or one the relay does not hold, gets no version; the request still
/// succeeds, so one database cannot fail the others.
pub(crate) async fn log_changed(
    State(state): State<Arc<AppState>>,
    Extension(verified): Extension<Caller>,
    body: Bytes,
) -> ApiResult<Json<LogChangedAnswer>> {
    let req = parse_verified::<LogChanged>(&verified, &body)?;
    req.check()?;
    let caller = verified.signer;
    let grants = state.grants.lock().await;
    let databases = req
        .databases
        .iter()
        .map(|id| {
            let readable = gate::parse_id(id, error_fields::DATABASES)
                .is_ok_and(|db| gate::admit(&grants, &db, &caller, Operation::Read).is_ok());
            DatabaseVersion {
                database_id: id.clone(),
                version: readable.then(|| database_version(&state.store.heads.list(id, None))),
            }
        })
        .collect();
    Ok(Json(LogChangedAnswer { databases }))
}

/// Keep a `log/read` page inside the response limit. A page that stops early ends with a cursor
/// at the entry after its last one, so the reader continues there. The first entry is always
/// kept, so a reader always moves forward.
fn fit_response(
    mut entries: Vec<ReadItem>,
    cursor: Option<String>,
    prefix: &str,
) -> ApiResult<(Vec<ReadItem>, Option<String>)> {
    let longest_cursor = format!("{prefix}{}:{}:{}", "0".repeat(64), "0".repeat(64), u64::MAX);
    let envelope = LogReadAnswer {
        entries: Vec::new(),
        cursor: Some(longest_cursor),
    };
    let mut used = json_bytes(&envelope)?;
    let mut cut = None;
    for (index, entry) in entries.iter().enumerate() {
        // The entry and the comma before it.
        let size = json_bytes(entry)? + 1;
        if index > 0 && used + size > crate::PLATFORM_PAYLOAD_MAX_BYTES {
            cut = Some(index);
            break;
        }
        used += size;
    }
    let Some(cut) = cut else {
        return Ok((entries, cursor));
    };
    // A segment carries its stream and ends at `last_seq`; an entry at `seq`.
    let (signer, stream, seq) = match &entries[cut - 1] {
        ReadItem::Segment { segment } => (
            Some(segment.signer.clone()),
            Some(segment.stream.clone()),
            Some(segment.last_seq),
        ),
        ReadItem::Entry { entry } => {
            let header = entry.header();
            (
                Some(header.signer.to_hex()),
                Some(header.stream.to_hex()),
                Some(header.seq),
            )
        }
        ReadItem::Unknown => (None, None, None),
    };
    let (Some(signer), Some(stream), Some(seq)) = (signer, stream, seq) else {
        return Err(ApiError::invalid(error_fields::ENTRIES));
    };
    let next_seq = seq
        .checked_add(1)
        .ok_or_else(|| ApiError::invalid(error_fields::ENTRIES))?;
    entries.truncate(cut);
    Ok((
        entries,
        Some(format!("{prefix}{signer}:{stream}:{next_seq}")),
    ))
}

fn json_bytes<T: Serialize>(value: &T) -> ApiResult<usize> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| ApiError::unavailable(error_fields::STORAGE))
}

/// Decode a request body whose signature was already verified. Its size is bound by
/// `PLATFORM_PAYLOAD_MAX_BYTES`, which the server applies to every request.
pub(crate) fn parse_body<T: serde::de::DeserializeOwned>(body: &[u8]) -> ApiResult<T> {
    serde_json::from_slice(body).map_err(|_| ApiError::invalid(error_fields::BODY))
}

/// Parse an already-authenticated request body as `E::Request` and check that the signed
/// database header names the body's database. A body that does not parse is 400
/// `invalid_request`, field `body`.
pub(crate) fn parse_verified<E: Endpoint>(verified: &Caller, body: &[u8]) -> ApiResult<E::Request> {
    let req: E::Request = parse_body(body)?;
    verified.check_database(E::database_id(&req))?;
    Ok(req)
}

/// A `log.read` body. A `limit` above what the protocol type holds parses as `u32::MAX`, so
/// [`LogReadRequest::check_limit`] refuses it as `batch_too_large`, field `limit`, in its place
/// among the checks.
fn parse_log_read(body: &[u8]) -> ApiResult<LogReadRequest> {
    if let Ok(req) = serde_json::from_slice::<LogReadRequest>(body) {
        return Ok(req);
    }
    let mut value: Value = parse_body(body)?;
    let Some(limit) = value
        .get_mut("limit")
        .filter(|limit| limit.as_u64().is_some_and(|n| n > u64::from(u32::MAX)))
    else {
        return Err(ApiError::invalid(error_fields::BODY));
    };
    *limit = Value::from(u32::MAX);
    serde_json::from_value(value).map_err(|_| ApiError::invalid(error_fields::BODY))
}

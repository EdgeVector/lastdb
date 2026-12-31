//! The shared state of the relay, `database.named`, and the parsing of authenticated bodies.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Extension, State};
use axum::Json;
use mutation_log::{DatabaseId, NodeKey, Operation};
use relay_protocol::{error_fields, Endpoint};
use tokio::sync::Mutex;

use crate::auth::Caller;
use crate::error::{ApiError, ApiResult};
use crate::gate;
use crate::grant_index::GrantIndex;
use crate::store::{now_ms, Store};

/// Shared process state.
pub(crate) struct AppState {
    pub(crate) store: Store,
    /// The databases and objects of Direct Sync.
    pub(crate) cloud_log: crate::cloud_log::CloudLog,
    pub(crate) listen_addr: std::net::SocketAddr,
    pub(crate) secret: Vec<u8>,
    pub(crate) grants: Mutex<GrantIndex>,
    /// The begin, the commit and the list of attachments do not run beside each other.
    pub(crate) blob_lock: Mutex<()>,
    /// Mailbox objects by address, for this process only (`mailbox`).
    pub(crate) mailbox: Mutex<std::collections::HashMap<String, axum::body::Bytes>>,
    /// The largest file an upload may declare. `None` sets no limit.
    pub(crate) max_blob_bytes: Option<u64>,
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
}

/// `database.named`: whether the caller is the owner or holds a grant of its own.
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
            .is_some_and(|state| state.role_at(&caller, now_ms()).is_some());
    if !named {
        return Err(ApiError::forbidden(error_fields::ROLE));
    }
    Ok(Json(relay_protocol::NamedMemberAnswer { named: true }))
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

//! Owner-socket JSON response envelope and I4 `HostError` mapping.

use fold_db::access::AccessContext;
use fold_db::error::FoldDbError;
use fold_db::fold_db_core::query::fill_wait::FILLING;
use fold_db::schema::SchemaError;
use fold_db::storage::StorageError;
use serde::Serialize;
use serde_json::{json, Value};

use crate::host::owned::OwnedError;
use crate::lastdb_uds::uds_http::UdsResponse;

/// The app API code of a write refused by a prepare-stop hold.
const UPGRADING_CODE: &str = lastdb_api::ErrorCode::Upgrading.as_str();
/// The app API code of a write to a joined shared database whose birth has not
/// arrived from the relay yet.
pub(in crate::exec) const BIRTH_PENDING_CODE: &str = lastdb_api::ErrorCode::BirthPending.as_str();
/// Seconds a caller waits before it retries a `birth_pending` write.
const BIRTH_PENDING_RETRY_SECS: u64 = lastdb_api::limits::BIRTH_PENDING_RETRY_SECS;
/// The app API code of a read through an alternate key that is still being
/// filled after the wait. The message keeps its text; the code is for programs.
pub(in crate::exec) const KEY_FILLING_CODE: &str = lastdb_api::ErrorCode::KeyFilling.as_str();
/// The app API code of a schema the node does not hold: the app declared it, but no schema of
/// that exact name is on this node (a missing install, or another node). Status 404 as before;
/// the message keeps its text, the code is for programs.
pub(in crate::exec) const SCHEMA_ABSENT_CODE: &str = lastdb_api::ErrorCode::SchemaAbsent.as_str();
/// Seconds a caller waits before it reads again through a `key_filling` key.
const KEY_FILLING_RETRY_SECS: u64 = lastdb_api::limits::KEY_FILLING_RETRY_SECS;

const OWNER_VISIBLE_STATUSES: &[u16] = &[400, 401, 402, 403, 404, 409, 413, 422, 423, 503, 507];

pub(in crate::exec) fn envelope<T: Serialize>(data: &T, user_hash: &str) -> Value {
    let mut map = serde_json::Map::new();
    if let Ok(Value::Object(fields)) = serde_json::to_value(data) {
        map.extend(
            fields
                .into_iter()
                .filter(|(k, _)| k != "ok" && k != "user_hash"),
        );
    } else {
        debug_assert!(false, "handler payload did not serialize to a JSON object");
        map.insert("contract_violation".into(), "non_object_payload".into());
    }
    map.insert("ok".into(), Value::Bool(true));
    map.insert("user_hash".into(), Value::String(user_hash.to_string()));
    Value::Object(map)
}

pub(in crate::exec) fn json_ok<T: serde::Serialize + ?Sized>(body: &T) -> UdsResponse {
    serde_json::to_vec(body).map_or_else(
        |_| content_free(500, "Internal Server Error"),
        |bytes| UdsResponse::new(200, "OK", bytes).with_header("Content-Type", "application/json"),
    )
}

pub(in crate::exec) fn content_free(status: u16, reason: &'static str) -> UdsResponse {
    UdsResponse::new(status, reason, reason.as_bytes().to_vec())
}

pub(in crate::exec) const fn status_reason(status: u16) -> &'static str {
    match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        413 => "Payload Too Large",
        422 => "Unprocessable Entity",
        423 => "Locked",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        507 => "Insufficient Storage",
        _ => "Internal Server Error",
    }
}

#[derive(Debug, Clone)]
pub(in crate::exec) struct HostError {
    pub(in crate::exec) status: u16,
    pub(in crate::exec) message: String,
    /// Boxed so the error stays small in a `Result`.
    structured_body: Option<Box<Value>>,
    /// Set when an app API refusal concerns one mutation in the list.
    pub(in crate::exec) index: Option<usize>,
    /// A fixed word for why a write condition did not hold.
    pub(in crate::exec) reason: Option<&'static str>,
    /// Seconds for a `Retry-After` header. Set only on a retryable refusal.
    pub(in crate::exec) retry_after: Option<u64>,
    /// The app API code when the status alone does not name the refusal.
    pub(in crate::exec) code: Option<&'static str>,
}

impl HostError {
    pub(in crate::exec) fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            structured_body: None,
            index: None,
            reason: None,
            retry_after: None,
            code: None,
        }
    }

    pub(in crate::exec) fn structured(
        status: u16,
        message: impl Into<String>,
        body: Value,
    ) -> Self {
        Self {
            status,
            message: message.into(),
            structured_body: Some(Box::new(body)),
            index: None,
            reason: None,
            retry_after: None,
            code: None,
        }
    }

    /// The refusal of a write while a prepare-stop hold is set.
    pub(in crate::exec) fn upgrading() -> Self {
        Self::structured(
            503,
            "the node is upgrading; retry",
            json!({
                "error": "upgrading",
                "retry_after_ms": crate::prepare_stop::RETRY_AFTER_MS,
            }),
        )
        .with_code(UPGRADING_CODE)
        .with_retry_after(crate::prepare_stop::RETRY_AFTER_MS.div_ceil(1000))
    }

    /// The refusal of a write to a shared database this device joined by id
    /// before its birth arrived from the relay. The sync loop pulls the birth;
    /// the same write succeeds after it.
    pub(in crate::exec) fn birth_pending() -> Self {
        let message = "this database has no signed birth on this node yet; retry after sync";
        Self::structured(
            503,
            message,
            json!({
                "error": BIRTH_PENDING_CODE,
                "message": message,
                "retry_after_ms": BIRTH_PENDING_RETRY_SECS * 1000,
            }),
        )
        .with_code(BIRTH_PENDING_CODE)
        .with_retry_after(BIRTH_PENDING_RETRY_SECS)
    }

    /// The refusal of a read through an alternate key that is still being
    /// filled once the node's wait is over. HTTP 400 and the message are as
    /// they were; the code and `Retry-After` say that the same read answers
    /// when the fill ends.
    pub(in crate::exec) fn key_filling() -> Self {
        Self::new(400, FILLING)
            .with_code(KEY_FILLING_CODE)
            .with_retry_after(KEY_FILLING_RETRY_SECS)
    }

    /// The refusal for a schema name that no schema on this node has. HTTP 404 and `message` are
    /// as they were; the code says it is the schema, not a database or a file, that is absent.
    pub(in crate::exec) fn schema_absent(message: impl Into<String>) -> Self {
        Self::new(404, message).with_code(SCHEMA_ABSENT_CODE)
    }

    pub(in crate::exec) fn internal(message: impl Into<String>) -> Self {
        Self::new(500, message)
    }

    /// The mutation this refusal concerns.
    pub(in crate::exec) fn at(mut self, index: usize) -> Self {
        self.index = Some(index);
        self
    }

    /// Why a write condition did not hold: `exists`, `absent`, or `revision`.
    pub(in crate::exec) fn with_reason(mut self, reason: &'static str) -> Self {
        self.reason = Some(reason);
        self
    }

    /// Name the refusal when the status maps to more than one cause.
    pub(in crate::exec) fn with_code(mut self, code: &'static str) -> Self {
        self.code = Some(code);
        self
    }

    pub(in crate::exec) fn with_retry_after(mut self, seconds: u64) -> Self {
        self.retry_after = Some(seconds);
        self
    }
}

/// A request reached a database whose store is not open on this node. The node opens it
/// again when it starts, so the refusal can be tried again.
impl From<crate::host::databases::Unavailable> for HostError {
    fn from(unavailable: crate::host::databases::Unavailable) -> Self {
        Self::new(503, unavailable.to_string())
    }
}

impl From<OwnedError> for HostError {
    fn from(error: OwnedError) -> Self {
        let (status, message) = error.status();
        Self::new(status, message)
    }
}

impl From<FoldDbError> for HostError {
    fn from(err: FoldDbError) -> Self {
        match err {
            FoldDbError::Schema(s) => Self::from(s),
            FoldDbError::Config(m) => Self::new(400, m),
            other => Self::internal(other.to_string()),
        }
    }
}

impl From<SchemaError> for HostError {
    fn from(err: SchemaError) -> Self {
        let or_empty = |v: Option<Value>| v.unwrap_or_else(|| json!({})).to_string();
        match &err {
            SchemaError::NotFound(m) => Self::new(404, m.clone()),
            SchemaError::StorageRead { .. } => Self::internal(err.to_string()),
            SchemaError::Blocked(m) if m == FILLING => Self::key_filling(),
            SchemaError::Blocked(m) => Self::structured(
                503,
                m.clone(),
                json!({
                    "error": "schema_blocked",
                    "retryable": true,
                    "retry_after_secs": 1,
                    "message": m,
                }),
            )
            .with_retry_after(1),
            SchemaError::InvalidCursor(m) => Self::new(400, m.clone()),
            s @ SchemaError::CasConflict { .. } => Self::new(409, or_empty(s.cas_conflict_body())),
            s @ SchemaError::RecordTooLarge { .. } => {
                Self::new(413, or_empty(s.field_value_too_large_body()))
            }
            SchemaError::ReadResourceLimit { detail } => Self::new(
                400,
                json!({
                    "error": "read_resource_limit", "retryable": false,
                    "message": detail, "hint": "request fewer records or fields",
                })
                .to_string(),
            ),
            SchemaError::WriteResourceLimit { detail } => {
                let kind = if detail.starts_with("compaction_behind:") {
                    "compaction_behind"
                } else {
                    "write_resource_limit"
                };
                Self::new(
                    503,
                    json!({ "error": kind, "retryable": true, "retry_after_secs": 2, "message": detail }).to_string(),
                )
                .with_retry_after(2)
            }
            s @ SchemaError::StorageFull { .. } => Self::new(507, or_empty(s.storage_full_body())),
            other => Self::new(400, other.to_string()),
        }
    }
}

impl From<StorageError> for HostError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::ReadResourceLimit { detail } => {
                Self::from(SchemaError::ReadResourceLimit { detail })
            }
            StorageError::WriteResourceLimit { detail } => {
                Self::from(SchemaError::WriteResourceLimit { detail })
            }
            e => Self::internal(e.to_string()),
        }
    }
}

pub(in crate::exec) fn render_typed<T: Serialize>(
    result: Result<T, HostError>,
    ctx: &AccessContext,
) -> UdsResponse {
    match result {
        Ok(reply) => json_ok(&reply),
        Err(err) => render(Err(err), ctx),
    }
}

pub(in crate::exec) fn render(
    result: Result<Value, HostError>,
    ctx: &AccessContext,
) -> UdsResponse {
    let e = match result {
        Ok(payload) => return json_ok(&envelope(&payload, ctx.user_id.as_str())),
        Err(e) => e,
    };
    let retry_after = e.retry_after;
    if e.status == 507 {
        tracing::warn!(target: "lastdb_node::exec", status = e.status, "handler storage full: {}", e.message);
    } else if e.status >= 500 && e.status != 503 {
        tracing::error!(target: "lastdb_node::exec", status = e.status, "handler error: {}", e.message);
    }
    let response = if !ctx.is_owner {
        content_free(e.status, status_reason(e.status))
    } else if !OWNER_VISIBLE_STATUSES.contains(&e.status) {
        content_free(500, "Internal Server Error")
    } else {
        owner_error_response(&e)
    };
    attach_retry(response, retry_after)
}

fn owner_error_response(error: &HostError) -> UdsResponse {
    let reason = status_reason(error.status);
    error.structured_body.as_ref().map_or_else(
        || UdsResponse::new(error.status, reason, error.message.clone().into_bytes()),
        |body| {
            serde_json::to_vec(body).map_or_else(
                |_| content_free(500, "Internal Server Error"),
                |bytes| {
                    UdsResponse::new(error.status, reason, bytes)
                        .with_header("Content-Type", "application/json")
                },
            )
        },
    )
}

fn attach_retry(response: UdsResponse, retry_after: Option<u64>) -> UdsResponse {
    match retry_after {
        Some(seconds) => response.with_header("Retry-After", seconds.to_string()),
        None => response,
    }
}

pub(in crate::exec) fn error_response(status: u16, msg: &str, ctx: &AccessContext) -> UdsResponse {
    render(Err(HostError::new(status, msg)), ctx)
}

pub(in crate::exec) fn map_host_err(op: &str, err: FoldDbError) -> HostError {
    let mut m = HostError::from(err);
    if m.status == 500 {
        m.message = format!("{op}: {}", m.message);
    }
    m
}

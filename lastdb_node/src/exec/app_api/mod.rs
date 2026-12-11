//! App API: `POST /v1/read` and `POST /v1/write`, list bodies, and one error shape.

use fold_db::schema::types::field::HashRangeFilter;
use lastdb_api::KeyInput;

use super::calling_app::active_app;
use super::reply::{content_free, json_ok, status_reason, HostError};
use super::schema_routes::resolve_schema_name;
use crate::host::Host;
use crate::lastdb_uds::uds_http::UdsResponse;

mod changes;
mod database;
mod databases;
mod databases_chain;
mod databases_contact;
mod file_place;
mod mailbox;
mod mailbox_crypto;
mod owner_file;
mod propose;
mod read;
mod refusal;
mod schema_metadata;
mod write;
mod write_file;
mod write_signed;

pub(in crate::exec) use changes::changes_route;
pub(in crate::exec) use database::{target, Target};
pub(in crate::exec) use databases::databases_route;
pub(in crate::exec) use mailbox::mailbox_route;
pub(in crate::exec) use propose::mutation_id;
pub(in crate::exec) use read::read_route;
pub(in crate::exec) use write::write_route;

fn bad(message: impl Into<String>) -> HostError {
    HostError::new(400, message)
}

/// The filter of one primary key. The hash names the record group and must not be empty.
fn key_filter(key: &KeyInput) -> Result<HashRangeFilter, HostError> {
    if key.hash.is_empty() {
        return Err(bad("key.hash is required"));
    }
    let hash = key.hash.clone();
    Ok(match key.range.clone() {
        Some(range) => HashRangeFilter::HashRangeKey { hash, range },
        None => HashRangeFilter::HashKey(hash),
    })
}

/// The storage key of a request key.
fn key_value(key: &KeyInput) -> fold_db::schema::types::KeyValue {
    fold_db::schema::types::KeyValue::new(Some(key.hash.clone()), key.range.clone())
}

const _: () = {
    assert!(fold_db::db_operations::CHANGES_PAGE == lastdb_api::limits::CHANGES_PAGE_CAP);
    assert!(
        fold_db::record_value::MAX_INLINE_FILE_BYTES == lastdb_api::limits::MAX_INLINE_FILE_BYTES
    );
};

/// The contract error of a refusal. A 500 hides its cause: the message is fixed and the
/// index, reason and detail are dropped. The other fields belong to a refusal the caller
/// can act on.
pub(in crate::exec) fn error_envelope(error: &HostError) -> lastdb_api::ErrorEnvelope {
    let status = lastdb_api::normalize_status(error.status);
    if status == 500 {
        return lastdb_api::Error::new(lastdb_api::ErrorCode::Internal, "internal error").into();
    }
    let code = error
        .code
        .and_then(lastdb_api::ErrorCode::from_wire)
        .unwrap_or_else(|| lastdb_api::ErrorCode::for_status(status));
    let reason = error.reason.and_then(|r| match r {
        "exists" => Some(lastdb_api::ErrorReason::Exists),
        "absent" => Some(lastdb_api::ErrorReason::Absent),
        "revision" => Some(lastdb_api::ErrorReason::Revision),
        _ => None,
    });
    lastdb_api::Error {
        code,
        message: error.message.clone(),
        index: error.index,
        reason,
        detail: error.detail.as_deref().cloned(),
    }
    .into()
}

pub(in crate::exec) fn fail(error: &HostError) -> UdsResponse {
    let status = lastdb_api::normalize_status(error.status);
    if status == 500 {
        tracing::error!(target: "lastdb_node::exec", status = error.status, "app api error: {}", error.message);
    }
    respond_error(status, &error_envelope(error), error.retry_after)
}

/// One error envelope at a normalized status, with `Retry-After` when the refusal is retryable.
fn respond_error(
    status: u16,
    envelope: &lastdb_api::ErrorEnvelope,
    retry_after: Option<u64>,
) -> UdsResponse {
    serde_json::to_vec(envelope).map_or_else(
        |_| content_free(500, "Internal Server Error"),
        |body| {
            let response = UdsResponse::new(status, status_reason(status), body)
                .with_header("Content-Type", "application/json");
            match retry_after {
                Some(seconds) => response.with_header(
                    lastdb_api::limits::headers::RETRY_AFTER,
                    seconds.to_string(),
                ),
                None => response,
            }
        },
    )
}

fn ok<T: serde::Serialize>(body: &T) -> UdsResponse {
    json_ok(body)
}

/// A refusal in the app API's one error shape, for the app socket itself.
pub(in crate::exec) fn refuse(status: u16, message: &str) -> UdsResponse {
    fail(&HostError::new(status, message))
}

/// On the app socket an app reads a schema only when its grant allows that schema.
/// `"*"` allows every schema. The owner socket carries no app and is not limited.
fn require_read(schema: &str) -> Result<(), HostError> {
    match active_app() {
        Some(app) if !app.read.allows(schema) => Err(HostError::new(
            403,
            format!("the app {} did not declare that it reads {schema}", app.app),
        )),
        _ => Ok(()),
    }
}

/// On the app socket a schema name is the exact name of a schema on the node.
/// Call it after `require_read` or `require_write`, and inside the database
/// the item names. The owner socket keeps loose matching.
fn require_exact_name(host: &Host, name: &str) -> Result<(), HostError> {
    if active_app().is_none() {
        return Ok(());
    }
    match resolve_schema_name(host, name) {
        Ok(Some(found)) if found == name => Ok(()),
        Err(error) if error.status >= 500 => Err(error),
        _ => Err(HostError::schema_absent(format!(
            "no schema is named {name}"
        ))),
    }
}

/// On the app socket an app writes a schema only when its grant allows that schema.
/// `"*"` allows every schema.
fn require_write(schema: &str) -> Result<(), HostError> {
    match active_app() {
        Some(app) if !app.write.allows(schema) => Err(HostError::new(
            403,
            format!(
                "the app {} did not declare that it writes {schema}",
                app.app
            ),
        )),
        _ => Ok(()),
    }
}

/// On the app socket an app uses only the extensions it declared.
fn require_extension(name: &str) -> Result<(), HostError> {
    match active_app() {
        Some(app) if !app.extensions.contains(name) => Err(HostError::new(
            403,
            format!("the app {} did not declare the extension {name}", app.app),
        )),
        _ => Ok(()),
    }
}

/// Schemas a named read grant limits `changes` to.
/// `None` means every schema: the owner socket, or a grant of `"*"`.
fn declared_reads() -> Option<Vec<String>> {
    active_app().and_then(|app| {
        app.read
            .names()
            .map(|names| names.iter().cloned().collect())
    })
}

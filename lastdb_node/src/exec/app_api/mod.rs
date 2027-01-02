//! App API: `POST /app/v6/read` and `POST /app/v6/write`, list bodies, and one error shape.

use fold_db::schema::types::field::HashRangeFilter;
use lastdb_api::KeyInput;

use super::calling_app::active_app;
use super::reply::{json_ok, HostError};
use super::schema_routes::resolve_schema_name;
use crate::host::Host;
use crate::lastdb_uds::uds_http::UdsResponse;

mod changes;
mod database;
mod databases;
mod databases_chain;
mod file_place;
mod mailbox;
mod mailbox_crypto;
mod owner_file;
mod propose;
mod read;
mod refusal;
mod schema_metadata;
mod transfers;
mod write;
mod write_file;
mod write_signed;

pub(in crate::exec) use changes::changes_route;
pub(in crate::exec) use database::{target, Target};
pub(in crate::exec) use databases::databases_route;
pub(in crate::exec) use mailbox::mailbox_route;
pub(in crate::exec) use propose::mutation_id;
pub(in crate::exec) use read::read_route;
#[cfg(feature = "direct-r2-dev")]
pub(in crate::exec) use read::restored;
pub(in crate::exec) use transfers::transfers_progress;
pub(in crate::exec) use write::write_route;

pub(in crate::exec) fn app_features() -> lastdb_api::AppFeaturesReply {
    let mut operations: Vec<_> = lastdb_api::ROUTES
        .iter()
        .filter(|route| route.surface == lastdb_api::route::Surface::App)
        .map(|route| route.operation_id.to_owned())
        .collect();
    operations.sort_unstable();
    let actions = operations
        .iter()
        .filter_map(|id| {
            let table = lastdb_api::action_table(id)?;
            let mut names: Vec<_> = table.iter().map(|row| row.0.to_owned()).collect();
            names.sort_unstable();
            Some((id.clone(), names))
        })
        .collect();
    lastdb_api::AppFeaturesReply {
        operations,
        actions: Some(actions),
        // These names describe request fields on the read and write item forms.
        request_options: Some(
            [
                ("read".to_owned(), vec!["via".to_owned()]),
                ("write".to_owned(), vec!["inline_file".to_owned()]),
            ]
            .into_iter()
            .collect(),
        ),
    }
}

/// `GET /app/v6/version`: the app API version, this node's key and build, and the closed lists
/// of capabilities and extensions.
pub(in crate::exec) fn app_version(host: &Host) -> lastdb_api::AppVersionReply {
    lastdb_api::AppVersionReply {
        app_api_version: lastdb_api::APP_API_VERSION,
        signer: mailbox_crypto::node_key(host),
        build: crate::version::build_version().to_owned(),
        extensions: lastdb_api::Extension::ALL.to_vec(),
    }
}

fn bad(message: impl Into<String>) -> HostError {
    HostError::new(lastdb_api::ErrorCode::InvalidRequest, message)
}

/// The refusal of a request body serde does not accept. A body that names a field or a
/// variant its type does not have is `unknown_fields`, as on every owner route
/// (`route_body`); any other parse failure is `invalid_request`.
fn refused_body(message: String) -> HostError {
    HostError::new(super::route_body::refusal_code(&message), message)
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
    if error.code == lastdb_api::ErrorCode::Internal {
        return lastdb_api::Error::new(lastdb_api::ErrorCode::Internal, "internal error").into();
    }
    error_envelope_raw(error).into()
}

/// The reply of a refusal: the error envelope at the status of its code, with `Retry-After`.
pub(in crate::exec) fn fail(error: &HostError) -> UdsResponse {
    super::reply::error_reply_with_retry(error_envelope_raw(error), error.retry_after_secs())
}

/// The contract error of a refusal before the 500 rule; `error_reply_with_retry` applies it
/// and logs the cause.
fn error_envelope_raw(error: &HostError) -> lastdb_api::Error {
    let retryable = error.code.retryable();
    lastdb_api::Error {
        code: error.code,
        message: error.message.clone(),
        retryable,
        retry_after_ms: error.retry_after_ms().filter(|_| retryable),
        request_id: None,
        index: error.index,
        reason: error.reason,
        detail: error.detail.clone(),
    }
}

/// The 200 reply of app API route `R`: an action reply converts into the route's reply union.
fn ok<R: lastdb_api::Route>(body: impl Into<R::Reply>) -> UdsResponse
where
    R::Reply: serde::Serialize,
{
    json_ok(&body.into())
}

/// On the app socket an app reads a schema only when its grant allows that schema.
/// `"*"` allows every schema. The owner socket carries no app and is not limited.
fn require_read(schema: &str) -> Result<(), HostError> {
    match active_app() {
        Some(app) if !app.read.allows(schema) => Err(HostError::new(
            lastdb_api::ErrorCode::PermissionDenied,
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
        Err(error) if error.status() >= 500 => Err(error),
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
            lastdb_api::ErrorCode::PermissionDenied,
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
            lastdb_api::ErrorCode::PermissionDenied,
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

#[cfg(feature = "direct-r2-dev")]
pub(in crate::exec) use write::write_direct_r2_fixture_record;

/// Read the single synthetic record through the owner API. Use the revision
/// returned by this device when replacing it, including on a restored home.
#[cfg(feature = "direct-r2-dev")]
pub(in crate::exec) async fn edit_dev_fixture(
    host: &Host,
    expected: &str,
    next: Option<&str>,
) -> Result<(), String> {
    use crate::lastdb_uds::uds_http::UdsRequest;
    use fold_db::access::AccessContext;
    use lastdb_api::{ReadByKey, ReadItem, ReadReply, ReadRequest, ReadResult, SchemaName};
    let point = ReadByKey::new(
        SchemaName("R2FixtureRecord".into()),
        KeyInput::new("first".into()),
    );
    let query = ReadRequest::new(vec![ReadItem::ByKey(point)]);
    let req = UdsRequest {
        method: "POST".into(),
        target: <lastdb_api::route::ReadRoute as lastdb_api::Route>::PATH.into(),
        headers: Vec::new(),
        body: serde_json::to_vec(&query).map_err(|_| "cannot encode DEV point read")?,
    };
    let response = read_route(&req, &AccessContext::owner(host.public_key()), host).await;
    let reply: ReadReply =
        serde_json::from_slice(&response.body).map_err(|_| "DEV point read failed")?;
    let [ReadResult::Records(page)] = reply.results.as_slice() else {
        return Err("DEV point read did not return a record page".into());
    };
    let [row] = page.records.as_slice() else {
        return Err("expected one DEV record".into());
    };
    if response.status != 200
        || page.next_cursor.is_some()
        || row.record.0.get("value").and_then(|v| v.as_str()) != Some(expected)
    {
        return Err("DEV record differs from the expected edit".into());
    }
    if let Some(value) = next {
        write_direct_r2_fixture_record(host, Some(row.revision.clone()), value).await?;
    }
    Ok(())
}

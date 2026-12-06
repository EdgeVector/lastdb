//! Read-granted schema metadata without database administration authority.

use std::collections::BTreeSet;

use lastdb_api::SchemasListReply;
use serde_json::{Map, Value};

use crate::exec::calling_app::active_app;
use crate::exec::reply::HostError;
use crate::lastdb_uds::uds_http::UdsResponse;

/// Only the existing `schemas` action may use read grants instead of the extension,
/// and only when the app has at least one read grant and omits an explicit `database` selector.
pub(super) fn authorize_body(bytes: &[u8]) -> Result<Map<String, Value>, HostError> {
    let body = super::databases::object(bytes);
    let schemas = body
        .as_ref()
        .ok()
        .and_then(|body| body.get("action"))
        .and_then(Value::as_str)
        == Some("schemas");
    if !schemas {
        // Preserve the extension refusal for every other action, including a
        // malformed body, before returning its parse or validation details.
        super::require_extension("databases")?;
    }
    let body = body?;
    if let Some(app) = active_app().filter(|app| !app.extensions.contains("databases")) {
        let no_reads = app.read.names().is_some_and(BTreeSet::is_empty);
        let explicit_database = body.get("database").is_some_and(|v| !v.is_null());
        if no_reads || explicit_database {
            super::require_extension("databases")?;
        }
    }
    Ok(body)
}

/// Admin callers keep the original response; read-only callers see only granted names
/// and never receive the owner's `user_hash`.
pub(super) fn restrict(response: UdsResponse) -> Result<UdsResponse, HostError> {
    let Some(app) = active_app().filter(|app| !app.extensions.contains("databases")) else {
        return Ok(response);
    };
    let mut reply: SchemasListReply = serde_json::from_slice(&response.body)
        .map_err(|_| HostError::internal("could not read the schema metadata"))?;
    let mut visible = BTreeSet::new();
    let mut schemas = Vec::with_capacity(reply.schemas.len());
    for schema in reply.schemas {
        let name = schema
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| HostError::internal("schema metadata has no name"))?;
        if app.read.allows(name) {
            visible.insert(name.to_owned());
            schemas.push(schema);
        }
    }
    reply.user_hash.clear();
    reply.schemas = schemas;
    reply.count = reply.schemas.len();
    reply
        .newer_identity_algo_schemas
        .retain(|name| visible.contains(name));
    reply.newer_identity_algo_count = reply.newer_identity_algo_schemas.len();
    Ok(super::ok(&reply))
}

//! Read-granted schema metadata without database administration authority.

use std::collections::BTreeSet;

use lastdb_api::{DatabasesRequest, SchemasListReply};

use crate::exec::calling_app::active_app;
use crate::exec::reply::HostError;

/// Parse the request. Only the `schemas` action may use read grants instead of the
/// extension, and only when the app has at least one read grant and omits an explicit
/// `database` selector. Every other action, and a body that does not parse, needs the
/// extension before the parse error is returned.
pub(super) fn authorize(bytes: &[u8]) -> Result<DatabasesRequest, HostError> {
    let parsed = serde_json::from_slice::<DatabasesRequest>(bytes);
    let Ok(DatabasesRequest::Schemas(schemas)) = &parsed else {
        super::require_extension("databases")?;
        return parsed
            .map_err(|error| super::refused_body(format!("invalid databases body: {error}")));
    };
    if let Some(app) = active_app().filter(|app| !app.extensions.contains("databases")) {
        let no_reads = app.read.names().is_some_and(BTreeSet::is_empty);
        if no_reads || schemas.database.is_some() {
            super::require_extension("databases")?;
        }
    }
    parsed.map_err(|error| super::refused_body(format!("invalid databases body: {error}")))
}

/// Admin callers keep the owner's reply; read-only callers see only granted names
/// and never receive the owner's `user_hash`.
pub(super) fn restrict(mut reply: SchemasListReply) -> SchemasListReply {
    let Some(app) = active_app().filter(|app| !app.extensions.contains("databases")) else {
        return reply;
    };
    let mut visible = BTreeSet::new();
    reply.schemas.retain(|schema| {
        let allowed = !schema.name.is_empty() && app.read.allows(&schema.name);
        if allowed {
            visible.insert(schema.name.clone());
        }
        allowed
    });
    reply.user_hash.clear();
    reply.count = reply.schemas.len();
    reply
        .newer_identity_algo_schemas
        .retain(|name| visible.contains(name));
    reply.newer_identity_algo_count = reply.newer_identity_algo_schemas.len();
    reply
}

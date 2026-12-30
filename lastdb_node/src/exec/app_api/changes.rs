//! `POST /app/v6/x/changes`: the app API extension that reads the numbered list of
//! changed record keys.

use fold_db::access::AccessContext;
use fold_db::db_operations::CHANGES_PAGE;
use lastdb_api::{ChangeEntry, ChangesReply, ChangesRequest, Key};

use super::{
    bad, database, declared_reads, fail, ok, require_exact_name, require_extension, require_read,
};
use crate::exec::reply::HostError;
use crate::exec::schema_routes::resolve_schema_name;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

pub(in crate::exec) async fn changes_route(
    req: &UdsRequest,
    _ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    match changes(host, &req.body).await {
        Ok(body) => UdsResponse::time_read_encoding(|| ok::<lastdb_api::route::ChangesRoute>(body)),
        Err(error) => fail(&error),
    }
}

async fn changes(host: &Host, body: &[u8]) -> Result<ChangesReply, HostError> {
    require_extension("changes")?;
    let request: ChangesRequest = serde_json::from_slice(body).map_err(|error| {
        super::refused_body(format!(
            "invalid {} body: {error}",
            <lastdb_api::route::ChangesRoute as lastdb_api::Route>::PATH
        ))
    })?;
    let mut filter_schemas = request.schemas.unwrap_or_default();
    if filter_schemas.iter().any(String::is_empty) {
        return Err(bad("a schema name must not be empty"));
    }
    // An app sees the schemas its read grant allows. Without a filter, a named
    // grant returns those names, and `"*"` returns every schema. An empty named
    // grant is refused. The owner socket has no grant and returns every schema.
    let implicit_declared = if filter_schemas.is_empty() {
        if let Some(declared) = declared_reads() {
            if declared.is_empty() {
                return Err(HostError::new(
                    lastdb_api::ErrorCode::PermissionDenied,
                    "the app declared no schema that it reads",
                ));
            }
            filter_schemas = declared;
            true
        } else {
            false
        }
    } else {
        for schema in &filter_schemas {
            require_read(schema)?;
        }
        false
    };
    // Zero reads the head without entries.
    let after = request.after.unwrap_or(0);
    let limit = request.limit.map_or(CHANGES_PAGE, |n| n.min(CHANGES_PAGE));
    let db = request.database.as_ref().map(|d| d.0.as_str());
    let read = async {
        // Entries carry the runtime schema name. On the owner socket a name
        // that resolves to no schema stays as written and matches nothing.
        // On the app socket an explicit schema filter must name a loaded schema;
        // when the filter comes implicitly from the app's declared reads, absent
        // schemas stay as exact names and simply match no entries.
        let mut schemas = Vec::with_capacity(filter_schemas.len());
        for name in &filter_schemas {
            if implicit_declared {
                schemas.push(name.clone());
            } else {
                require_exact_name(host, name)?;
                schemas.push(resolve_schema_name(host, name)?.unwrap_or_else(|| name.clone()));
            }
        }
        let page = host
            .records()?
            .db_ops()
            .changes_after(after, limit, &schemas)
            .await?;
        let entries = page
            .changes
            .into_iter()
            .map(|change| ChangeEntry {
                seq: change.seq,
                schema: change.schema,
                key: Key {
                    hash: change.hash,
                    range: change.range,
                },
                deleted: change.deleted,
            })
            .collect();
        Ok(ChangesReply {
            id: page.id,
            head: page.head,
            through: page.through,
            gap: page.gap,
            changes: entries,
        })
    };
    if request.refresh.unwrap_or(false) {
        database::run_refresh(db, host, read).await
    } else {
        database::run_in(db, host, read).await
    }
}

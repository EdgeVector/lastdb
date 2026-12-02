//! `POST /v1/x/changes`: the app API extension that reads the numbered list of
//! changed record keys.

use fold_db::access::AccessContext;
use fold_db::db_operations::CHANGES_PAGE;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    bad, database, declared_reads, fail, ok, require_exact_name, require_extension, require_read,
};
use crate::exec::reply::HostError;
use crate::exec::schema_routes::resolve_schema_name;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChangesBody {
    #[serde(default)]
    database: Option<String>,
    #[serde(default)]
    after: u64,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    schemas: Vec<String>,
}

pub(in crate::exec) async fn changes_route(
    req: &UdsRequest,
    _ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    match changes(host, &req.body).await {
        Ok(body) => ok(&body),
        Err(error) => fail(&error),
    }
}

async fn changes(host: &Host, body: &[u8]) -> Result<Value, HostError> {
    require_extension("changes")?;
    let mut request: ChangesBody = serde_json::from_slice(body)
        .map_err(|error| bad(format!("invalid /v1/x/changes body: {error}")))?;
    if request.schemas.iter().any(String::is_empty) {
        return Err(bad("a schema name must not be empty"));
    }
    // An app sees the schemas its read grant allows. Without a filter, a named
    // grant returns those names, and `"*"` returns every schema. An empty named
    // grant is refused. The owner socket has no grant and returns every schema.
    let implicit_declared = if request.schemas.is_empty() {
        if let Some(declared) = declared_reads() {
            if declared.is_empty() {
                return Err(HostError::new(
                    403,
                    "the app declared no schema that it reads",
                ));
            }
            request.schemas = declared;
            true
        } else {
            false
        }
    } else {
        for schema in &request.schemas {
            require_read(schema)?;
        }
        false
    };
    // Zero reads the head without entries.
    let limit = request.limit.map_or(CHANGES_PAGE, |n| n.min(CHANGES_PAGE));
    database::run_in(request.database.as_deref(), host, async {
        // Entries carry the runtime schema name. On the owner socket a name
        // that resolves to no schema stays as written and matches nothing.
        // On the app socket an explicit schema filter must name a loaded schema;
        // when the filter comes implicitly from the app's declared reads, absent
        // schemas stay as exact names and simply match no entries.
        let mut schemas = Vec::with_capacity(request.schemas.len());
        for name in &request.schemas {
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
            .changes_after(request.after, limit, &schemas)
            .await?;
        let entries: Vec<Value> = page
            .changes
            .iter()
            .map(|change| {
                json!({
                    "seq": change.seq, "schema": change.schema,
                    "key": { "hash": change.hash, "range": change.range },
                    "deleted": change.deleted,
                })
            })
            .collect();
        Ok(json!({
            "id": page.id, "head": page.head, "through": page.through,
            "gap": page.gap, "changes": entries,
        }))
    })
    .await
}

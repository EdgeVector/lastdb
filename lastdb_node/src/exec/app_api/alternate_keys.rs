//! `PUT /v1/x/alternate-keys` and `GET /v1/x/alternate-keys`: declare the
//! alternate keys of one schema on this device, and read each key's state.
//!
//! The keys live in the store's local sidecar (`data/local/alt-keys/`), not
//! in the schema, the records, the cloud log, or a snapshot. A `PUT` replaces
//! the schema's whole key set and is idempotent. On the app socket the call
//! takes the `databases` extension, and the app's write grant for the schema
//! (`PUT`) or its read grant (`GET`). The owner socket is not limited.

use std::collections::BTreeMap;

use fold_db::access::AccessContext;
use fold_db::fold_db_core::alt_keys::AlternateKeyStatus;
use schema_types::alternate_key_recipe::{AlternateKeyRecipe, AlternateKeySet};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    bad, database, fail, ok, require_exact_name, require_extension, require_read, require_write,
};
use crate::exec::reply::HostError;
use crate::exec::schema_routes::resolve_schema_name;
use crate::exec::wire::query_value;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeclareBody {
    #[serde(default)]
    database: Option<String>,
    schema: String,
    keys: BTreeMap<String, AlternateKeyRecipe>,
}

pub(in crate::exec) async fn alternate_keys_route(
    req: &UdsRequest,
    _ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let answer = if req.method == "PUT" {
        declare(host, &req.body).await
    } else {
        status(host, &req.target).await
    };
    match answer {
        Ok(body) => ok(&body),
        Err(error) => fail(&error),
    }
}

async fn declare(host: &Host, body: &[u8]) -> Result<Value, HostError> {
    require_extension("databases")?;
    let request: DeclareBody = serde_json::from_slice(body)
        .map_err(|error| bad(format!("invalid /v1/x/alternate-keys body: {error}")))?;
    database::alternate_keys_in(request.database.as_deref(), host, async {
        let schema = schema_name(host, &request.schema, require_write)?;
        let set = AlternateKeySet {
            schema: schema.clone(),
            keys: request.keys.clone(),
        };
        let keys = host.records()?.declare_alternate_keys(&set).await?;
        Ok(reply(&schema, &keys))
    })
    .await
}

async fn status(host: &Host, target: &str) -> Result<Value, HostError> {
    require_extension("databases")?;
    let requested = query_value(target, "schema")
        .ok_or_else(|| bad("the schema query parameter is required"))?;
    let selector = query_value(target, "database");
    database::alternate_keys_in(selector.as_deref(), host, async {
        let schema = schema_name(host, &requested, require_read)?;
        let keys = host.records()?.alternate_key_status(&schema).await?;
        Ok(reply(&schema, &keys))
    })
    .await
}

/// The schema's runtime name. On the app socket the app's grant must allow
/// the schema (`grant`: the write grant for a declaration, the read grant for
/// the status), and the name must be exact.
fn schema_name(
    host: &Host,
    name: &str,
    grant: fn(&str) -> Result<(), HostError>,
) -> Result<String, HostError> {
    if name.is_empty() {
        return Err(bad("a schema name must not be empty"));
    }
    grant(name)?;
    require_exact_name(host, name)?;
    Ok(resolve_schema_name(host, name)?.unwrap_or_else(|| name.to_owned()))
}

fn reply(schema: &str, keys: &[AlternateKeyStatus]) -> Value {
    json!({ "schema": schema, "keys": keys })
}

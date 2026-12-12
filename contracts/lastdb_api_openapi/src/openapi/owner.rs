//! OpenAPI 3.1.0 generator for the owner socket API
//! (`contracts/snapshots/lastdb-owner-api.openapi.json`).

use serde_json::{json, Value};

use crate::openapi::{component_schemas, paths, socket_rule, GENERATED_MARK};
use lastdb_api::limits::sockets::OWNER_SOCKET_FILE_NAME;
use lastdb_api::route::Surface;
use lastdb_api::version::API_VERSION;

/// Build the complete OpenAPI 3.1.0 document for `contracts/snapshots/lastdb-owner-api.openapi.json`.
#[must_use]
pub fn owner_api_document() -> Value {
    let schemas = component_schemas(Surface::Owner, lastdb_api::cli::register_schemas);
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "LastDB owner socket API",
            "version": API_VERSION.to_string(),
            "description": format!(
                "{GENERATED_MARK} by `cargo run -p lastdb_api_openapi --features schema --bin lastdb-api-openapi -- --owner`. Do not edit: change the types under `contracts/lastdb_api`. Owner-only control and maintenance API served on `{OWNER_SOCKET_FILE_NAME}`. info.version is the node api_version; any change to this document changes it. The owner socket also serves every `/v1/*` route of `contracts/snapshots/lastdb-app-api.openapi.json` without requiring `X-LastDB-App` or enforcing the app body cap (an `X-LastDB-App` header is honored on `declare_schema`, `/api/apps/declare-schema`, and `/api/databases/{{database}}/apps/declare-schema` to apply cross-namespace `retention` and `field_keys` limits when it differs from `app_id`). Every request object and every reply object is closed, and every refusal is an ErrorEnvelope."
            )
        },
        "x-lastdb-socket": socket_rule(),
        "paths": paths::paths(Surface::Owner),
        "components": {
            "responses": paths::responses(),
            "schemas": schemas
        }
    })
}

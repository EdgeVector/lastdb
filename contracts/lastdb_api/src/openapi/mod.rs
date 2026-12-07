//! OpenAPI 3.1.0 generator for the LastDB App API (`contracts/snapshots/lastdb-app-api.openapi.json`).

use schemars::JsonSchema;
use serde_json::{json, Map, Value};

use crate::limits::{
    APP_MAX_BODY_BYTES, CHANGES_KEPT, CHANGES_PAGE_CAP, CHANGES_PAGE_DEFAULT,
    MANIFEST_ACCESS_ENTRIES, MAX_MUTATIONS, READS_PER_REQUEST, READ_PAGE_CAP, READ_PAGE_DEFAULT,
};
use crate::version::{API_VERSION, LAUNCHER_ENVIRONMENT};

mod normalize;
mod owner;
mod owner_paths;
mod paths;

pub use owner::owner_api_document;

/// Marker present in `info.description` so breaking-change tooling distinguishes
/// crate-generated OpenAPI snapshots from legacy hand-written JSON.
pub const GENERATED_MARK: &str = "Generated from the lastdb_api crate";

/// Every App API schema root, collected in one `schema_for!` run so all 82 named
/// component schemas are emitted under `components.schemas`.
#[derive(JsonSchema)]
#[allow(dead_code)]
struct AppApiContract {
    read_req: crate::ReadRequest,
    read_reply: crate::ReadReply,
    write_req: crate::WriteRequest,
    write_pending: crate::WritePending,
    write_result: crate::WriteResult,
    app_bind_req: crate::AppBindExtensionRequest,
    app_bind_reply: crate::AppBindExtensionReply,
    mailbox_req: crate::MailboxRequest,
    mailbox_reply: crate::MailboxReply,
    changes_req: crate::ChangesRequest,
    changes_reply: crate::ChangesReply,
    databases_req: crate::DatabasesRequest,
    databases_reply: crate::DatabasesReply,
    manifest_access: crate::ManifestAccess,
    listing_access: crate::ListingAccess,
}

/// Build the complete OpenAPI 3.1.0 document for `contracts/snapshots/lastdb-app-api.openapi.json`.
///
/// # Panics
/// Never in practice: all schemas serialize to plain JSON values.
#[must_use]
pub fn app_api_document() -> Value {
    let root = serde_json::to_value(schemars::schema_for!(AppApiContract))
        .expect("a JSON Schema is a JSON value");
    let raw_schemas = root
        .get("$defs")
        .or_else(|| root.get("definitions"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let schemas = normalize::schemas(raw_schemas);

    let launcher_env: Map<String, Value> = LAUNCHER_ENVIRONMENT
        .iter()
        .map(|(k, v)| ((*k).to_owned(), Value::String((*v).to_owned())))
        .collect();

    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "LastDB app API",
            "version": API_VERSION.to_string(),
            "description": format!(
                "{GENERATED_MARK} by `cargo run -p lastdb_api --features schema --bin lastdb-api-openapi`. Do not edit: change the types under `contracts/lastdb_api`. The app API lastdbd serves today: POST /v1/read, POST /v1/write, and the extensions under /v1/x/<name>, each a POST. info.version is the node api_version. Extensions carry no version: adding one does not change api_version, and removing one is refused. The app socket accepts a request body of at most {APP_MAX_BODY_BYTES} bytes. The owner socket does not use that cap. On the app socket a whole-request refusal uses the error object. A read that fails one item returns HTTP 200 and puts the same error object in that item."
            )
        },
        "x-lastdb-extensions-carry-version": false,
        "x-lastdb-app-socket-max-body-bytes": APP_MAX_BODY_BYTES,
        "x-lastdb-limits": {
            "reads_per_request": READS_PER_REQUEST,
            "mutations_per_request": MAX_MUTATIONS,
            "read_page_default": READ_PAGE_DEFAULT,
            "read_page_cap": READ_PAGE_CAP,
            "changes_page_default": CHANGES_PAGE_DEFAULT,
            "changes_page_cap": CHANGES_PAGE_CAP,
            "changes_kept": CHANGES_KEPT,
            "manifest_access_entries": MANIFEST_ACCESS_ENTRIES
        },
        "x-lastdb-launcher-environment": launcher_env,
        "security": [{}, { "app": [] }],
        "paths": paths::app_paths(),
        "components": {
            "securitySchemes": paths::security_schemes(),
            "responses": paths::responses(),
            "schemas": schemas
        }
    })
}

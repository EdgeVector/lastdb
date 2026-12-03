//! OpenAPI 3.1.0 generator for `contracts/snapshots/exemem-cloud.openapi.json`.

use schemars::JsonSchema;
use serde_json::{json, Value};

use crate::{auth, node_release, openapi_paths, registry};

/// Marker in `info.description` identifying crate-generated Exemem cloud snapshots.
pub const GENERATED_MARK: &str = "Generated from the exemem_cloud_api crate";

/// Root container referencing all Exemem Cloud API wire DTOs for single-pass schema emission.
#[derive(JsonSchema)]
#[allow(dead_code)]
struct ExememCloudContract {
    empty_req: auth::EmptyRequest,
    cli_register_req: auth::CliRegisterRequest,
    cli_register_res: auth::CliRegisterResponse,
    payment_status_res: auth::PaymentStatusResponse,
    payment_hosted_url_res: auth::PaymentHostedUrlResponse,
    dev_key_create_res: auth::DeveloperKeyCreateResponse,
    dev_key_list_res: auth::DeveloperKeyListResponse,
    dev_key_revoke_req: auth::DeveloperKeyRevokeRequest,
    dev_key_revoke_res: auth::DeveloperKeyRevokeResponse,
    cloud_api_error: auth::CloudApiError,
    index_sig: registry::IndexSignatureEnvelope,
    publish_app_req: registry::PublishAppRequest,
    publish_app_res: registry::PublishAppResponse,
    withdraw_app_req: registry::WithdrawAppRequest,
    withdraw_app_res: registry::WithdrawAppResponse,
    registry_health_res: registry::RegistryHealthResponse,
    owner_app_res: registry::OwnerAppResponse,
    interface_list: registry::InterfaceListDoc,
    rank_doc: registry::RankDocumentDto,
    node_list: node_release::NodeList,
}

/// Build the complete OpenAPI 3.1.0 document for `contracts/snapshots/exemem-cloud.openapi.json`.
///
/// # Panics
/// Never in practice: all schemas serialize to plain JSON values.
#[must_use]
pub fn document() -> Value {
    let root = serde_json::to_value(schemars::schema_for!(ExememCloudContract))
        .expect("Exemem cloud JSON schemas serialize");
    let mut defs = root
        .get("$defs")
        .or_else(|| root.get("definitions"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for schema in defs.values_mut() {
        normalize(schema);
    }

    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Exemem Cloud API (non-relay)",
            "version": "1",
            "description": format!(
                "{GENERATED_MARK} by `cargo run -p exemem_cloud_api --features schema --bin exemem-cloud-openapi`. Do not edit: change the types under `contracts/exemem_cloud_api`. Covers Exemem account registration, billing/payments, developer API keys, app registry publication/inspection/withdrawal, and signed static index, rank, and node release documents. Environment-specific origins and pinned Ed25519 keys live in `lastdb_node/environments.json`."
            )
        },
        "servers": [
            {
                "url": "https://{exemem_api_host}",
                "description": "Exemem account, payments, and developer API-key origin (environments.json: exemem_api)",
                "variables": { "exemem_api_host": { "default": "api.exemem.example" } }
            },
            {
                "url": "https://{registry_api_host}",
                "description": "App registry write/owner API origin (environments.json: registry_api)",
                "variables": { "registry_api_host": { "default": "registry-api.exemem.example" } }
            },
            {
                "url": "https://{index_host}",
                "description": "Signed static app list, rank, and node release index origin (environments.json: registry_index / node_index)",
                "variables": { "index_host": { "default": "index.exemem.example" } }
            }
        ],
        "paths": openapi_paths::paths(),
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "description": "Account API key (from /api/auth/cli/register) or developer API key (em_<48 hex>)"
                }
            },
            "schemas": defs
        }
    })
}

fn normalize(value: &mut Value) {
    let Value::Object(obj) = value else {
        return;
    };
    obj.remove("$schema");
    if let Some(Value::String(target)) = obj.get_mut("$ref") {
        for prefix in ["#/$defs/", "#/definitions/"] {
            if let Some(name) = target.strip_prefix(prefix) {
                *target = format!("#/components/schemas/{name}");
                break;
            }
        }
    }
    for key in ["properties", "$defs", "definitions"] {
        if let Some(Value::Object(map)) = obj.get_mut(key) {
            for child in map.values_mut() {
                normalize(child);
            }
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(child) = obj.get_mut(key) {
            normalize(child);
        }
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(Value::Array(items)) = obj.get_mut(key) {
            for child in items {
                normalize(child);
            }
        }
    }
}

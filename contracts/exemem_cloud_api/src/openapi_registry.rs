//! App registry write/inspect/withdraw/revoke paths for `exemem-cloud.openapi.json`.

use serde_json::{json, Map, Value};

use crate::registry::{
    REGISTRY_APPS_PATH, REGISTRY_APP_PATH_TEMPLATE, REGISTRY_APP_REVOKE_PATH_TEMPLATE,
    REGISTRY_APP_ROTATE_KEY_PATH_TEMPLATE, REGISTRY_APP_WITHDRAW_PATH_TEMPLATE,
    REGISTRY_HEALTH_PATH,
};

fn schema_ref(name: &str) -> Value {
    json!({ "$ref": format!("#/components/schemas/{name}") })
}

fn json_content(schema_name: &str) -> Value {
    json!({
        "application/json": { "schema": schema_ref(schema_name) }
    })
}

fn err_response(description: &str) -> Value {
    json!({
        "description": description,
        "content": json_content("CloudApiError")
    })
}

fn ok_response(description: &str, schema_name: &str) -> Value {
    json!({
        "description": description,
        "content": json_content(schema_name)
    })
}

fn path_param(name: &str, description: &str) -> Value {
    json!({
        "name": name,
        "in": "path",
        "required": true,
        "description": description,
        "schema": { "type": "string" }
    })
}

pub(super) fn add_registry_paths(map: &mut Map<String, Value>) {
    let bearer = json!([{ "bearerAuth": [] }]);
    map.insert(
        REGISTRY_APPS_PATH.to_owned(),
        json!({
            "post": {
                "summary": "Publish a signed app interface release to the registry",
                "security": bearer,
                "requestBody": { "required": true, "content": json_content("PublishAppRequest") },
                "responses": {
                    "200": ok_response("App release listed", "PublishAppResponse"),
                    "401": err_response("Rejected developer API key"),
                    "403": err_response("Paid subscription required"),
                    "409": err_response("Stale publisher key or conflicting listing")
                }
            }
        }),
    );
    map.insert(
        REGISTRY_APP_PATH_TEMPLATE.to_owned(),
        json!({
            "get": {
                "summary": "Inspect owned app metadata, private list prefix, and published interfaces",
                "security": bearer,
                "parameters": [path_param("app_id", "Lowercase app identifier")],
                "responses": {
                    "200": ok_response("Owner app metadata and interfaces", "OwnerAppResponse"),
                    "401": err_response("Rejected developer API key"),
                    "404": err_response("App not found or not owned by caller")
                }
            }
        }),
    );
    map.insert(
        REGISTRY_APP_WITHDRAW_PATH_TEMPLATE.to_owned(),
        json!({
            "post": {
                "summary": "Withdraw a published app release from a channel and API version",
                "security": bearer,
                "parameters": [path_param("app_id", "Lowercase app identifier")],
                "requestBody": { "required": true, "content": json_content("WithdrawAppRequest") },
                "responses": {
                    "200": ok_response("Withdrawal confirmation", "WithdrawAppResponse"),
                    "401": err_response("Rejected developer API key"),
                    "404": err_response("Listing not found")
                }
            }
        }),
    );
    map.insert(
        REGISTRY_APP_REVOKE_PATH_TEMPLATE.to_owned(),
        json!({
            "post": {
                "summary": "Submit a root-signed app release or key revocation",
                "security": bearer,
                "parameters": [path_param("app_id", "Lowercase app identifier")],
                "requestBody": { "required": true, "content": json_content("SignedAppRevocation") },
                "responses": {
                    "200": ok_response("Revocation confirmation", "RevokeAppResponse"),
                    "401": err_response("Rejected developer API key"),
                    "403": err_response("Root owner key required"),
                    "404": err_response("App not found"),
                    "409": err_response("Stale publisher key")
                }
            }
        }),
    );
    super::openapi_tarball::add_tarball_path(map, &bearer);
    add_rotate_key_path(map, &bearer);
    map.insert(
        REGISTRY_HEALTH_PATH.to_owned(),
        json!({
            "get": {
                "summary": "Check app registry API health and active environment",
                "responses": {
                    "200": ok_response("Registry environment identity", "RegistryHealthResponse")
                }
            }
        }),
    );
}

fn add_rotate_key_path(map: &mut Map<String, Value>, bearer: &Value) {
    map.insert(
        REGISTRY_APP_ROTATE_KEY_PATH_TEMPLATE.to_owned(),
        json!({
            "post": {
                "summary": "Rotate the root publisher key for an owned app",
                "security": bearer,
                "parameters": [path_param("app_id", "Lowercase app identifier")],
                "requestBody": { "required": true, "content": json_content("RotateAppKeyRequest") },
                "responses": {
                    "200": ok_response("Rotated root publisher key confirmation", "RotateAppKeyResponse"),
                    "400": err_response("Invalid key or rotation signature"),
                    "401": err_response("Rejected developer API key"),
                    "403": err_response("Root owner key required"),
                    "404": err_response("App not found"),
                    "409": err_response("Stale publisher key")
                }
            }
        }),
    );
}

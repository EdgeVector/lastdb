//! OpenAPI path table for `contracts/snapshots/exemem-cloud.openapi.json`.

use serde_json::{json, Map, Value};

use crate::auth::{
    CLI_REGISTER_PATH, DEVELOPER_API_KEYS_PATH, PAYMENTS_CHECKOUT_PATH, PAYMENTS_PORTAL_PATH,
    PAYMENTS_STATUS_PATH,
};
use crate::node_release::{NODE_LIST_PATH_TEMPLATE, NODE_TARGETS};
use crate::registry::{
    REGISTRY_APPS_PATH, REGISTRY_APP_PATH_TEMPLATE, REGISTRY_APP_WITHDRAW_PATH_TEMPLATE,
    REGISTRY_HEALTH_PATH, REGISTRY_LIST_PATH_TEMPLATE, REGISTRY_PRIVATE_LIST_PATH_TEMPLATE,
    REGISTRY_PRIVATE_RELEASE_LIST_PATH_TEMPLATE,
    REGISTRY_PRIVATE_SIGNED_RELEASE_LIST_PATH_TEMPLATE, REGISTRY_RANK_PATH_TEMPLATE,
    REGISTRY_RELEASE_LIST_PATH_TEMPLATE, REGISTRY_SIGNED_RELEASE_LIST_PATH_TEMPLATE,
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

fn path_param_schema(name: &str, description: &str, schema: Value) -> Value {
    json!({
        "name": name,
        "in": "path",
        "required": true,
        "description": description,
        "schema": schema
    })
}

fn signed_get(summary: &str, schema_name: &str, params: &[Value]) -> Value {
    json!({
        "get": {
            "summary": summary,
            "parameters": params,
            "responses": {
                "200": ok_response(summary, schema_name),
                "403": { "description": "Object absent or inaccessible" },
                "404": { "description": "Object absent" }
            }
        }
    })
}

/// Emit all non-relay Exemem Cloud API paths.
pub(super) fn paths() -> Value {
    let mut map = Map::new();
    add_auth_paths(&mut map);
    add_registry_paths(&mut map);
    add_signed_index_paths(&mut map);
    Value::Object(map)
}

fn add_auth_paths(map: &mut Map<String, Value>) {
    let bearer = json!([{ "bearerAuth": [] }]);
    map.insert(
        CLI_REGISTER_PATH.to_owned(),
        json!({
            "post": {
                "summary": "Self-register a node identity and issue an account API key",
                "requestBody": { "required": true, "content": json_content("CliRegisterRequest") },
                "responses": {
                    "200": ok_response("Registered account API key and user_hash", "CliRegisterResponse"),
                    "400": err_response("Invalid Ed25519 signature, timestamp, or device_id"),
                    "429": err_response("Rate limit exceeded")
                }
            }
        }),
    );
    add_payment_paths(map, &bearer);
    map.insert(
        DEVELOPER_API_KEYS_PATH.to_owned(),
        json!({
            "post": {
                "summary": "Issue a new developer API key for app registry publication",
                "security": bearer,
                "requestBody": { "required": true, "content": json_content("EmptyRequest") },
                "responses": {
                    "200": ok_response("Newly created developer API key", "DeveloperKeyCreateResponse"),
                    "400": err_response("Invalid developer API key request"),
                    "401": err_response("Rejected cloud API key"),
                    "403": err_response("Paid subscription required (code: PAID_ACCOUNT_REQUIRED)"),
                    "429": err_response("Rate limit exceeded")
                }
            },
            "get": {
                "summary": "List developer API key prefixes for the authenticated account",
                "security": bearer,
                "responses": {
                    "200": ok_response("Developer API key metadata rows", "DeveloperKeyListResponse"),
                    "401": err_response("Rejected cloud API key")
                }
            },
            "delete": {
                "summary": "Revoke a developer API key by prefix",
                "security": bearer,
                "requestBody": { "required": true, "content": json_content("DeveloperKeyRevokeRequest") },
                "responses": {
                    "200": ok_response("Revoked confirmation", "DeveloperKeyRevokeResponse"),
                    "400": err_response("Invalid key prefix"),
                    "401": err_response("Rejected cloud API key"),
                    "404": err_response("Developer API key prefix not found")
                }
            }
        }),
    );
}

fn add_payment_paths(map: &mut Map<String, Value>, bearer: &Value) {
    map.insert(
        PAYMENTS_STATUS_PATH.to_owned(),
        json!({
            "get": {
                "summary": "Inspect cloud subscription and billing state for the authenticated account",
                "security": bearer,
                "responses": {
                    "200": ok_response("Account payment status", "PaymentStatusResponse"),
                    "401": err_response("Rejected cloud API key")
                }
            }
        }),
    );
    map.insert(
        PAYMENTS_CHECKOUT_PATH.to_owned(),
        json!({
            "post": {
                "summary": "Create a hosted Stripe Checkout session URL",
                "security": bearer,
                "requestBody": { "required": true, "content": json_content("EmptyRequest") },
                "responses": {
                    "200": ok_response("Hosted checkout URL", "PaymentHostedUrlResponse"),
                    "400": err_response("Invalid billing checkout request"),
                    "401": err_response("Rejected cloud API key"),
                    "429": err_response("Rate limit exceeded")
                }
            }
        }),
    );
    map.insert(
        PAYMENTS_PORTAL_PATH.to_owned(),
        json!({
            "post": {
                "summary": "Create a hosted Stripe Billing Portal session URL",
                "security": bearer,
                "requestBody": { "required": true, "content": json_content("EmptyRequest") },
                "responses": {
                    "200": ok_response("Hosted billing portal URL", "PaymentHostedUrlResponse"),
                    "400": err_response("Invalid billing portal request"),
                    "401": err_response("Rejected cloud API key"),
                    "404": err_response("No billing profile for account"),
                    "429": err_response("Rate limit exceeded")
                }
            }
        }),
    );
}

fn add_registry_paths(map: &mut Map<String, Value>) {
    let bearer = json!([{ "bearerAuth": [] }]);
    let app_id_param = path_param_schema(
        "app_id",
        "Lowercase app identifier",
        json!({ "type": "string", "pattern": "^[a-z0-9-]{1,40}$" }),
    );
    map.insert(
        REGISTRY_APPS_PATH.to_owned(),
        json!({
            "post": {
                "summary": "Publish a signed app interface release to the registry",
                "security": bearer,
                "requestBody": { "required": true, "content": json_content("PublishAppRequest") },
                "responses": {
                    "200": ok_response("App release listed", "PublishAppResponse"),
                    "400": err_response("Invalid app declaration, signature, or dependencies"),
                    "401": err_response("Rejected developer API key"),
                    "403": err_response("Paid subscription required"),
                    "409": err_response("Stale publisher key or conflicting listing"),
                    "429": err_response("Rate limit exceeded")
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
                "parameters": [app_id_param.clone()],
                "responses": {
                    "200": ok_response("Owner app metadata and interfaces", "OwnerAppResponse"),
                    "401": err_response("Rejected developer API key"),
                    "403": err_response("App not owned by caller"),
                    "404": err_response("App not found")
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
                "parameters": [app_id_param],
                "requestBody": { "required": true, "content": json_content("WithdrawAppRequest") },
                "responses": {
                    "200": ok_response("Withdrawal confirmation", "WithdrawAppResponse"),
                    "400": err_response("Invalid channel or API version"),
                    "401": err_response("Rejected developer API key"),
                    "403": err_response("App not owned by caller"),
                    "404": err_response("Listing not found")
                }
            }
        }),
    );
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

fn add_signed_index_paths(map: &mut Map<String, Value>) {
    let app_channel = path_param_schema(
        "channel",
        "Release channel (stable | next)",
        json!({ "type": "string", "enum": ["stable", "next"] }),
    );
    let api_version = path_param_schema(
        "api_version",
        "App API major version (e.g. 1)",
        json!({ "type": "integer", "minimum": 1 }),
    );
    let list_params = vec![app_channel.clone(), api_version.clone()];
    let private_params = vec![
        path_param_schema(
            "prefix",
            "32-character lowercase hex owner private list prefix",
            json!({ "type": "string", "pattern": "^[0-9a-f]{32}$" }),
        ),
        app_channel,
        api_version,
    ];
    let node_params = vec![
        path_param_schema(
            "channel",
            "Node release channel (stable | nightly)",
            json!({ "type": "string", "enum": ["stable", "nightly"] }),
        ),
        path_param_schema(
            "target",
            "Target triple (e.g. aarch64-apple-darwin)",
            json!({ "type": "string", "enum": NODE_TARGETS }),
        ),
    ];
    add_versioned_index_paths(map, &list_params, &private_params);
    for (template, doc_summary, sig_summary, schema, params) in [
        (
            REGISTRY_LIST_PATH_TEMPLATE,
            "Fetch signed public app interface list",
            "Fetch Ed25519 signature envelope for public app interface list",
            "InterfaceListDoc",
            list_params.as_slice(),
        ),
        (
            REGISTRY_PRIVATE_LIST_PATH_TEMPLATE,
            "Fetch signed private app interface list",
            "Fetch Ed25519 signature envelope for private app interface list",
            "InterfaceListDoc",
            private_params.as_slice(),
        ),
        (
            REGISTRY_RANK_PATH_TEMPLATE,
            "Fetch signed app and schema dependency rank document",
            "Fetch Ed25519 signature envelope for rank document",
            "RankDocumentDto",
            list_params.as_slice(),
        ),
        (
            NODE_LIST_PATH_TEMPLATE,
            "Fetch signed LastDB node release list",
            "Fetch Ed25519 signature envelope for node release list",
            "NodeList",
            node_params.as_slice(),
        ),
    ] {
        map.insert(template.to_owned(), signed_get(doc_summary, schema, params));
        map.insert(
            format!("{template}.sig"),
            signed_get(sig_summary, "IndexSignatureEnvelope", params),
        );
    }
}

fn add_versioned_index_paths(map: &mut Map<String, Value>, public: &[Value], private: &[Value]) {
    for (path, params) in [
        (REGISTRY_RELEASE_LIST_PATH_TEMPLATE, public),
        (REGISTRY_PRIVATE_RELEASE_LIST_PATH_TEMPLATE, private),
    ] {
        map.insert(
            path.to_owned(),
            signed_get(
                "Fetch diagnostic versioned release catalogue",
                "VersionedInterfaceListDoc",
                params,
            ),
        );
        map.insert(
            format!("{path}.sig"),
            signed_get(
                "Fetch diagnostic catalogue signature",
                "IndexSignatureEnvelope",
                params,
            ),
        );
    }
    for (path, params) in [
        (REGISTRY_SIGNED_RELEASE_LIST_PATH_TEMPLATE, public),
        (REGISTRY_PRIVATE_SIGNED_RELEASE_LIST_PATH_TEMPLATE, private),
    ] {
        map.insert(
            path.to_owned(),
            signed_get(
                "Fetch atomic versioned catalogue and signature",
                "SignedInterfaceListEnvelope",
                params,
            ),
        );
    }
}

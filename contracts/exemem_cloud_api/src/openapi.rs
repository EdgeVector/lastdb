//! OpenAPI 3.1.0 generator for `contracts/snapshots/exemem-cloud.openapi.json`.

use schemars::JsonSchema;
use serde_json::{json, Value};

use crate::{auth, bulletin, mailbox, node_release, openapi_paths, registry};

/// Marker in `info.description` identifying crate-generated Exemem cloud snapshots.
pub const GENERATED_MARK: &str = "Generated from the exemem_cloud_api crate";

/// Root container referencing all Exemem Cloud API wire DTOs for single-pass schema emission.
#[derive(JsonSchema)]
#[allow(dead_code)]
struct ExememCloudContract {
    empty_req: auth::EmptyRequest,
    payment_checkout_req: auth::PaymentCheckoutRequest,
    cli_register_req: auth::CliRegisterRequest,
    cli_register_res: auth::CliRegisterResponse,
    payment_status_res: auth::PaymentStatusResponse,
    payment_hosted_url_res: auth::PaymentHostedUrlResponse,
    dev_key_create_req: auth::DeveloperKeyCreateRequest,
    dev_key_create_res: auth::DeveloperKeyCreateResponse,
    dev_key_list_res: auth::DeveloperKeyListResponse,
    dev_key_revoke_req: auth::DeveloperKeyRevokeRequest,
    dev_key_revoke_res: auth::DeveloperKeyRevokeResponse,
    dev_earnings_res: auth::DeveloperEarningsResponse,
    dev_bill_credit_req: auth::DeveloperBillCreditRequest,
    dev_bill_credit_res: auth::DeveloperBillCreditResponse,
    cloud_api_error: auth::CloudApiError,
    bulletin_put_req: bulletin::BulletinPutRequest,
    bulletin_put_res: bulletin::BulletinPutResponse,
    bulletin_get_req: bulletin::BulletinGetRequest,
    bulletin_get_res: bulletin::BulletinGetResponse,
    bulletin_list_req: bulletin::BulletinListRequest,
    bulletin_list_res: bulletin::BulletinListResponse,
    bulletin_delete_req: bulletin::BulletinDeleteRequest,
    bulletin_delete_res: bulletin::BulletinDeleteResponse,
    mailbox_upload_req: mailbox::MailboxUploadRequest,
    mailbox_upload_res: mailbox::MailboxUploadResponse,
    mailbox_voucher_req: mailbox::MailboxVoucherRequest,
    mailbox_voucher_res: mailbox::MailboxVoucherResponse,
    mailbox_invite_upload_req: mailbox::MailboxInviteUploadRequest,
    index_sig: registry::IndexSignatureEnvelope,
    publish_app_req: registry::PublishAppRequest,
    publish_app_res: registry::PublishAppResponse,
    withdraw_app_req: registry::WithdrawAppRequest,
    withdraw_app_res: registry::WithdrawAppResponse,
    registry_health_res: registry::RegistryHealthResponse,
    owner_app_res: registry::OwnerAppResponse,
    interface_list: registry::InterfaceListDoc,
    versioned_interface_list: registry::VersionedInterfaceListDoc,
    signed_interface_list: registry::SignedInterfaceListEnvelope,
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
    normalize_definitions(&mut defs);

    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "Exemem Cloud API (non-relay)",
            "version": "1",
            "description": format!(
                "{GENERATED_MARK} by `cargo run -p exemem_cloud_api --features schema --bin exemem-cloud-openapi`. Do not edit: change the types under `contracts/exemem_cloud_api`. Covers Exemem account registration, billing/payments, developer API keys, app registry publication/inspection/withdrawal, signed static index, rank, and node release documents, and the contract-only encrypted mailbox upload, invite voucher, and invite upload. Public mailbox reads use https://mailbox.dev.lastdb.com/m/{{address}} (DEV) and https://mailbox.lastdb.com/m/{{address}} (PROD), and /d/{{address}} on the same hosts. Bulletin routes remain. Environment-specific origins and pinned Ed25519 keys live in `lastdb_node/environments.json`."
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

fn normalize_definitions(defs: &mut serde_json::Map<String, Value>) {
    // Generic wire structs share fields; stable aliases preserve the v1
    // component references and expose the new grammar separately.
    let aliases = [
        (
            registry::InterfaceListEntry::schema_name().into_owned(),
            "InterfaceListEntry",
        ),
        (
            registry::VersionedInterfaceListEntry::schema_name().into_owned(),
            "VersionedInterfaceListEntry",
        ),
        (
            registry::InterfaceListDoc::schema_name().into_owned(),
            "InterfaceListDoc",
        ),
        (
            registry::VersionedInterfaceListDoc::schema_name().into_owned(),
            "VersionedInterfaceListDoc",
        ),
    ];
    for (source, target) in &aliases {
        if let Some(schema) = defs.remove(source) {
            defs.insert((*target).to_owned(), schema);
        }
    }
    for schema in defs.values_mut() {
        normalize(schema, &aliases);
    }
}

fn normalize(value: &mut Value, aliases: &[(String, &str)]) {
    let Value::Object(obj) = value else {
        return;
    };
    obj.remove("$schema");
    if let Some(Value::String(target)) = obj.get_mut("$ref") {
        for prefix in ["#/$defs/", "#/definitions/"] {
            if let Some(name) = target.strip_prefix(prefix) {
                let name = aliases
                    .iter()
                    .find(|(source, _)| source == name)
                    .map_or(name, |(_, alias)| *alias);
                *target = format!("#/components/schemas/{name}");
                break;
            }
        }
    }
    for key in ["properties", "$defs", "definitions"] {
        if let Some(Value::Object(map)) = obj.get_mut(key) {
            for child in map.values_mut() {
                normalize(child, aliases);
            }
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(child) = obj.get_mut(key) {
            normalize(child, aliases);
        }
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(Value::Array(items)) = obj.get_mut(key) {
            for child in items {
                normalize(child, aliases);
            }
        }
    }
}

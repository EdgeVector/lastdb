//! OpenAPI 3.1.0 generator for `contracts/snapshots/lastdb-cloud.openapi.json`.
//!
//! `paths` come from [`crate::route::ROUTES`]; `components.schemas` come from the request and
//! reply types of those routes plus the shared error envelope and nested registry documents.

use schemars::SchemaGenerator;
use serde_json::{json, Map, Value};

use crate::route;

mod normalize;
mod paths;

/// Marker in `info.description` identifying crate-generated LastDB Cloud snapshots.
pub const GENERATED_MARK: &str = "Generated from the lastdb_cloud_api crate";

fn component_schemas() -> Map<String, Value> {
    let mut generator = SchemaGenerator::default();
    route::register_schemas(&mut generator);
    let _ = generator.subschema_for::<crate::error::CloudApiError>();
    let _ = generator.subschema_for::<crate::auth::DeveloperKeyRow>();
    let _ = generator.subschema_for::<crate::auth::UsageLink>();
    let _ = generator.subschema_for::<crate::registry::RegistryTarballMeta>();
    let _ = generator.subschema_for::<crate::node_release::Release>();
    let _ = generator.subschema_for::<crate::node_release::Binary>();
    let _ = generator.subschema_for::<crate::node_release::Rollout>();
    // The payloads of the signed list, rank, recommendation, store and health envelopes, and the signed
    // statements. No route serves them bare; a reader decodes them from the base64 member that carries them.
    let _ = generator.subschema_for::<crate::registry::VersionedInterfaceListDoc>();
    let _ = generator.subschema_for::<crate::registry::RankDocumentDto>();
    let _ = generator.subschema_for::<crate::registry::RecommendDocumentDto>();
    let _ = generator.subschema_for::<crate::registry::HealthDocumentDto>();
    let _ = generator.subschema_for::<crate::registry_store::StoreDocumentDto>();
    let _ = generator.subschema_for::<crate::registry_profile::AppProfileStatement>();
    let _ = generator.subschema_for::<crate::registry::AppReleaseStatement>();
    let _ = generator.subschema_for::<crate::registry::AppKeyRotationStatement>();
    // What `lastdb app list --json` prints: a list as a reader holds it after verification.
    let _ = generator.subschema_for::<crate::registry::VerifiedInterfaceList>();
    let _ = generator.subschema_for::<crate::registry::VerifiedListEntry>();
    normalize::schemas(generator.definitions().clone())
}

/// Build the complete OpenAPI 3.1.0 document for `contracts/snapshots/lastdb-cloud.openapi.json`.
#[must_use]
pub fn document() -> Value {
    let schemas = component_schemas();
    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "LastDB Cloud API (non-relay)",
            "version": crate::CLOUD_API_VERSION.to_string(),
            "description": format!(
                "{GENERATED_MARK} by `cargo run -p lastdb_cloud_api --features schema --bin lastdb-cloud-openapi`. Do not edit: change the types under `contracts/lastdb_cloud_api`. Covers LastDB Cloud account registration, billing/payments, developer API keys, app registry publication/inspection/withdrawal, signed app list (`/lists/v3`), rank (`/rank/v2`) and node release list (`/node/v2`) documents, whose trees are versioned by their own grammar, and the encrypted mailbox upload, invite voucher, and invite upload. Public mailbox reads use `GET /m/{{address}}` and `GET /d/{{address}}` against the environment's `mailbox_origin`. Environment-specific origins and pinned Ed25519 keys live in `lastdb_node/environments.json` and runtime DEV configuration. A request object is closed: an unknown field is refused (400 invalid_request). A reply object, a refusal and a signed document are open: a reader ignores a member it does not know, and reads an enum value it does not know as unknown. A refusal is CloudApiError: one snake_case code, retryable, an optional retry_after_ms (also the Retry-After header) and an optional request_id; a client with an unknown code retries 429 and 503 only. The Stripe webhook and the app registry's developer key check are internal routes, not part of this contract."
            )
        },
        "servers": [
            {
                "url": "https://{cloud_api_host}",
                "description": "LastDB Cloud account, payments, and developer API-key origin (environments.json: cloud_api)",
                "variables": { "cloud_api_host": { "default": "api.lastdb-cloud.example" } }
            },
            {
                "url": "https://{registry_api_host}",
                "description": "App registry write/owner API origin (environments.json: registry_api)",
                "variables": { "registry_api_host": { "default": "registry-api.lastdb-cloud.example" } }
            },
            {
                "url": "https://{index_host}",
                "description": "Signed app list, rank, and node release list trees (environments.json: registry_api)",
                "variables": { "index_host": { "default": "index.lastdb-cloud.example" } }
            }
        ],
        "paths": paths::paths(),
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "description": format!("Device API key (from {}) or developer API key. A key is opaque: at most {} visible ASCII characters.", crate::auth::CLI_REGISTER_PATH, crate::auth::MAX_API_KEY_BYTES)
                }
            },
            "schemas": schemas
        }
    })
}

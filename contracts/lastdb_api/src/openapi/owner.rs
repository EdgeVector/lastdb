//! OpenAPI 3.1.0 generator for the Tier 2 LastDB Owner Socket API
//! (`contracts/snapshots/lastdb-owner-api.openapi.json`).

use schemars::JsonSchema;
use serde_json::{json, Value};

use crate::limits::sockets::OWNER_SOCKET_FILE_NAME;
use crate::openapi::{normalize, owner_paths, GENERATED_MARK};
use crate::version::{API_VERSION, MIN_SUPPORTED_API_VERSION};

/// Every Tier 2 Owner Socket API schema root, collected in one `schema_for!` run.
#[derive(JsonSchema)]
#[allow(dead_code)]
struct OwnerApiContract {
    health_ok: crate::HealthOkReply,
    health_err: crate::HealthErrorReply,
    version_reply: crate::VersionReply,
    auto_identity: crate::AutoIdentityReply,
    boot_identity: crate::BootIdentityReply,
    app_bind_req: crate::AppBindRequest,
    app_bind_reply: crate::AppBindReply,
    app_register_req: crate::AppRegisterRequest,
    app_register_reply: crate::AppRegisterReply,
    app_unregister_req: crate::AppUnregisterRequest,
    app_unregister_reply: crate::AppUnregisterReply,
    app_declare_req: crate::AppDeclareSchemaRequest,
    app_declare_reply: crate::AppDeclareSchemaReply,
    schemas_list: crate::SchemasListReply,
    schema_detail: crate::SchemaDetailReply,
    seed_system_req: crate::SeedSystemSchemaRequest,
    seed_system_reply: crate::SeedSystemSchemaReply,
    drop_schema_req: crate::DropSchemaRequest,
    drop_schema_reply: crate::DropSchemaReply,
    status_reply: crate::StatusReply,
    ops_reply: crate::CliOpsJson,
    admin_shed_reply: crate::AdminShedReply,
    envelope_ok: crate::EnvelopeOkReply,
    cloud_wake: crate::CloudWakeReply,
    db_schemas_reply: crate::DbSchemasReply,
    db_flush_reply: crate::DbFlushReply,
    db_cleanup_req: crate::DbCleanupRequest,
    db_cleanup_reply: crate::DbCleanupReply,
    db_native_status_req: crate::DbNativeStatusRequest,
    db_native_status_reply: crate::DbNativeStatusReply,
    db_delete_ledger_reply: crate::DbDeleteLedgerReply,
    db_retention_req: crate::DbSchemaRetentionRequest,
    db_retention_reply: crate::DbSchemaRetentionReply,
    db_alt_index_req: crate::DbAlternateIndexRequest,
    db_alt_index_reply: crate::DbAlternateIndexReply,
    backup_snapshot_req: crate::BackupSnapshotRequest,
    backup_snapshot_post: crate::BackupSnapshotPostReply,
    backup_snapshot_get: crate::BackupSnapshotGetReply,
    prepare_stop_req: crate::PrepareStopRequest,
    prepare_stop_reply: crate::PrepareStopReply,
    prepare_stop_cancel_reply: crate::PrepareStopCancelReply,
    create_db_req: crate::CreateDatabaseRequest,
    accept_db_req: crate::AcceptDatabaseLinkRequest,
    db_list_reply: crate::DatabasesListReply,
    db_one_reply: crate::DatabasesDatabaseReply,
    db_write_status_req: crate::DatabaseWriteStatusRequest,
    db_write_status_reply: crate::DatabasesStatusReply,
    db_share_link_reply: crate::DatabasesShareLinkReply,
    error_envelope: crate::ErrorEnvelope,
}

/// Build the complete OpenAPI 3.1.0 document for `contracts/snapshots/lastdb-owner-api.openapi.json`.
///
/// # Panics
/// Never in practice: all schemas serialize to plain JSON values.
#[must_use]
pub fn owner_api_document() -> Value {
    let root = serde_json::to_value(schemars::schema_for!(OwnerApiContract))
        .expect("a JSON Schema is a JSON value");
    let raw_schemas = root
        .get("$defs")
        .or_else(|| root.get("definitions"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let schemas = normalize::schemas(raw_schemas);

    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "LastDB owner socket API",
            "version": API_VERSION.to_string(),
            "description": format!(
                "{GENERATED_MARK} by `cargo run -p lastdb_api --features schema --bin lastdb-api-openapi -- --owner`. Do not edit: change the types under `contracts/lastdb_api`. Tier 2 owner-only control and maintenance API served on `{OWNER_SOCKET_FILE_NAME}` (min_supported_api_version={MIN_SUPPORTED_API_VERSION}). The owner socket also serves all Tier 1 `/v1/*` routes defined in `contracts/snapshots/lastdb-app-api.openapi.json` without requiring `X-LastDB-App` or enforcing the 8 MiB body cap (optional `X-LastDB-App` header attribution is honored on `declare_schema`, `/api/apps/declare-schema`, and `/api/databases/{{database}}/apps/declare-schema` to apply cross-namespace `retention` and `field_keys` limits when `X-LastDB-App != app_id`). Changes to the owner surface are tracked against `API_VERSION` by `scripts/lints/api_surface.py`."
            )
        },
        "x-lastdb-tier": 2,
        "x-lastdb-socket": OWNER_SOCKET_FILE_NAME,
        "x-lastdb-min-supported-api-version": MIN_SUPPORTED_API_VERSION,
        "paths": owner_paths::owner_paths(),
        "components": {
            "responses": owner_paths::owner_responses(),
            "schemas": schemas
        }
    })
}

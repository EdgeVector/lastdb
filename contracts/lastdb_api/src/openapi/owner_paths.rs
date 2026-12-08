//! Path, parameter, and response definitions for the Tier 2 Owner Socket API OpenAPI document.

use serde_json::{json, Map, Value};

use crate::limits::headers::{
    IDEMPOTENCY_KEY, RETRY_AFTER, X_LASTDB_APP, X_LASTDB_CLIENT, X_LASTDB_CONSUMER_PID,
};

pub(super) fn owner_responses() -> Value {
    json!({
        "PlainError": {
            "description": "Owner-socket error (plain text message, or structured JSON on specific routes).",
            "headers": {
                RETRY_AFTER: {
                    "description": "Seconds to wait before retrying a retryable 503 refusal.",
                    "schema": { "type": "integer", "minimum": 1 }
                }
            },
            "content": {
                "text/plain": { "schema": { "type": "string" } },
                "application/json": { "schema": { "type": "object" } }
            }
        },
        "AppError": {
            "description": "Structured ErrorEnvelope returned by /api/apps/bind.",
            "content": {
                "application/json": {
                    "schema": { "$ref": "#/components/schemas/ErrorEnvelope" }
                }
            }
        }
    })
}

fn client_header_param() -> Value {
    json!({
        "name": X_LASTDB_CLIENT,
        "in": "header",
        "required": false,
        "description": "Optional client label reported by GET /api/ops.",
        "schema": { "type": "string" }
    })
}

fn consumer_pid_header_param() -> Value {
    json!({
        "name": X_LASTDB_CONSUMER_PID,
        "in": "header",
        "required": false,
        "description": "Optional positive process ID (> 1) of the process consuming the bound socket so the daemon retains the binding while that process or process group remains alive.",
        "schema": { "type": "string" }
    })
}

fn app_header_param() -> Value {
    json!({
        "name": X_LASTDB_APP,
        "in": "header",
        "required": false,
        "description": "Optional calling app attribution (e.g. set by `lastdb app install`). When present and different from `app_id`, cross-namespace `retention` and `field_keys` limits apply.",
        "schema": { "type": "string" }
    })
}

fn db_path_param() -> Value {
    json!({
        "name": "database",
        "in": "path",
        "required": true,
        "description": "Database selector (64-hex database ID or alias, 1..=64 [A-Za-z0-9_-] bytes).",
        "schema": { "type": "string" }
    })
}

fn schema_path_param() -> Value {
    json!({
        "name": "name",
        "in": "path",
        "required": true,
        "description": "URL-encoded schema name (single path segment, no slash).",
        "schema": { "type": "string" }
    })
}

fn query_param(name: &str, schema_type: &str, desc: &str) -> Value {
    json!({
        "name": name,
        "in": "query",
        "required": false,
        "description": desc,
        "schema": { "type": schema_type }
    })
}

fn json_resp(description: &str, schema: &str) -> Value {
    json!({
        "description": description,
        "content": {
            "application/json": { "schema": { "$ref": format!("#/components/schemas/{schema}") } }
        }
    })
}

fn json_ok_resp(schema: &str) -> Value {
    json_resp("Success.", schema)
}

fn get_op(id: &str, summary: &str, resp: &str, extra_params: Vec<Value>) -> Value {
    let mut params = vec![client_header_param()];
    params.extend(extra_params);
    json!({
        "operationId": id,
        "summary": summary,
        "parameters": params,
        "responses": {
            "200": json_ok_resp(resp),
            "default": { "$ref": "#/components/responses/PlainError" }
        }
    })
}

fn post_op(
    id: &str,
    summary: &str,
    req_schema: Option<&str>,
    req_required: bool,
    resp: &str,
    extra_params: Vec<Value>,
) -> Value {
    let mut params = vec![client_header_param()];
    params.extend(extra_params);
    let mut op = json!({
        "operationId": id,
        "summary": summary,
        "parameters": params,
        "responses": {
            "200": json_ok_resp(resp),
            "default": { "$ref": "#/components/responses/PlainError" }
        }
    });
    if let Some(schema) = req_schema {
        op["requestBody"] = json!({
            "required": req_required,
            "content": {
                "application/json": { "schema": { "$ref": format!("#/components/schemas/{schema}") } }
            }
        });
    }
    op
}

fn add_core_paths(paths: &mut Map<String, Value>) {
    paths.insert(
        "/health".into(),
        json!({
            "get": {
                "operationId": "health",
                "summary": "Liveness and protocol capabilities probe.",
                "parameters": [client_header_param()],
                "responses": {
                    "200": json_ok_resp("HealthOkReply"),
                    "503": json_resp("Daemon unavailable or worker queue saturated.", "HealthErrorReply")
                }
            }
        }),
    );
    paths.insert(
        "/api/version".into(),
        json!({ "get": get_op("version", "Protocol versions, build, capabilities, and extensions.", "VersionReply", vec![]) }),
    );
    paths.insert(
        "/api/apps/bind".into(),
        json!({
            "post": {
                "operationId": "appsBind",
                "summary": "Bind an installed app socket to a target database.",
                "parameters": [client_header_param(), consumer_pid_header_param()],
                "requestBody": {
                    "required": true,
                    "content": { "application/json": { "schema": { "$ref": "#/components/schemas/AppBindRequest" } } }
                },
                "responses": {
                    "200": json_ok_resp("AppBindReply"),
                    "default": { "$ref": "#/components/responses/AppError" }
                }
            }
        }),
    );
    paths.insert(
        "/api/apps/register".into(),
        json!({ "post": post_op("appsRegister", "Register an installed app grant.", Some("AppRegisterRequest"), true, "AppRegisterReply", vec![]) }),
    );
    paths.insert(
        "/api/apps/unregister".into(),
        json!({ "post": post_op("appsUnregister", "Remove an installed app grant.", Some("AppUnregisterRequest"), true, "AppUnregisterReply", vec![]) }),
    );
    paths.insert(
        "/api/status".into(),
        json!({ "get": get_op("status", "Node build, worker pools, cloud sync, spool, commit log, and databases.", "StatusReply", vec![]) }),
    );
    paths.insert(
        "/api/ops".into(),
        json!({ "get": get_op("ops", "Live request, schema, and write-phase counters.", "CliOpsJson", vec![]) }),
    );
    paths.insert(
        "/api/cloud/wake".into(),
        json!({ "post": post_op("cloudWake", "Wake the background relay sync loop.", None, false, "CloudWakeReply", vec![]) }),
    );
    paths.insert(
        "/api/backup/snapshot".into(),
        json!({
            "get": get_op("backupSnapshotStatus", "Poll a requested snapshot or reclaim sweep.", "BackupSnapshotGetReply", vec![
                query_param("database", "string", "Optional database selector (defaults to personal)."),
                query_param("nonce", "string", "Snapshot request nonce."),
                query_param("reclaim", "string", "Reclaim sweep request nonce.")
            ]),
            "post": post_op("backupSnapshotRequest", "Request a snapshot or relay blob reclaim sweep.", Some("BackupSnapshotRequest"), true, "BackupSnapshotPostReply", vec![])
        }),
    );
    paths.insert(
        "/api/system/auto-identity".into(),
        json!({ "get": get_op("systemAutoIdentity", "Node public key and user hash.", "AutoIdentityReply", vec![]) }),
    );
    paths.insert(
        "/api/system/boot-identity".into(),
        json!({ "get": get_op("systemBootIdentity", "Daemon process PID, boot timestamp, and build.", "BootIdentityReply", vec![]) }),
    );
    paths.insert(
        "/api/system/prepare-stop".into(),
        json!({ "post": post_op("systemPrepareStop", "Hold new writes and flush spool to relay before daemon stop.", Some("PrepareStopRequest"), false, "PrepareStopReply", vec![]) }),
    );
    paths.insert(
        "/api/system/prepare-stop/cancel".into(),
        json!({ "post": post_op("systemPrepareStopCancel", "Cancel an active prepare-stop write hold.", None, false, "PrepareStopCancelReply", vec![]) }),
    );
}

fn add_database_control_paths(paths: &mut Map<String, Value>) {
    let idem = json!({
        "name": IDEMPOTENCY_KEY,
        "in": "header",
        "required": false,
        "description": "Optional retry key (1..=128 visible ASCII bytes; mutually exclusive with databaseId).",
        "schema": { "type": "string" }
    });
    paths.insert(
        "/api/databases".into(),
        json!({
            "get": get_op("databasesList", "List registered databases on this node.", "DatabasesListReply", vec![]),
            "post": post_op("databasesCreate", "Create or join an owned database.", Some("CreateDatabaseRequest"), true, "DatabasesDatabaseReply", vec![idem])
        }),
    );
    paths.insert(
        "/api/databases/accept".into(),
        json!({ "post": post_op("databasesAccept", "Accept a share link and register the database.", Some("AcceptDatabaseLinkRequest"), true, "DatabasesDatabaseReply", vec![]) }),
    );
    paths.insert(
        "/api/databases/{database}/write/status".into(),
        json!({ "post": post_op("databaseWriteStatus", "Poll the decision status of a pending write proposal.", Some("DatabaseWriteStatusRequest"), true, "DatabasesStatusReply", vec![db_path_param()]) }),
    );
    paths.insert(
        "/api/databases/{database}/share/link".into(),
        json!({ "post": post_op("databaseShareLink", "Mint a share link for a database.", None, false, "DatabasesShareLinkReply", vec![db_path_param()]) }),
    );
}

fn add_store_routes(
    paths: &mut Map<String, Value>,
    prefix: &str,
    id_prefix: &str,
    base_params: &[Value],
) {
    let schema_params = |extra: Vec<Value>| {
        let mut p = base_params.to_vec();
        p.extend(extra);
        p
    };
    paths.insert(
        format!("{prefix}/schemas"),
        json!({ "get": get_op(&format!("{id_prefix}ListSchemas"), "List loaded schemas.", "SchemasListReply", schema_params(vec![
            query_param("include_full", "boolean", "Include full schema fields and transforms."),
            query_param("include_definition_ids", "boolean", "Include definition_id and field_keys."),
            query_param("include_definitions", "boolean", "Include canonical DeclarativeSchemaDefinition.")
        ])) }),
    );
    paths.insert(
        format!("{prefix}/schema/{{name}}"),
        json!({ "get": get_op(&format!("{id_prefix}GetSchema"), "Read one schema and its alternate-key fill states.", "SchemaDetailReply", schema_params(vec![schema_path_param()])) }),
    );
    paths.insert(
        format!("{prefix}/apps/declare-schema"),
        json!({ "post": post_op(&format!("{id_prefix}AppsDeclareSchema"), "Declare an app-owned schema.", Some("AppDeclareSchemaRequest"), true, "AppDeclareSchemaReply", schema_params(vec![app_header_param()])) }),
    );
    paths.insert(
        format!("{prefix}/schemas/seed-system"),
        json!({ "post": post_op(&format!("{id_prefix}SeedSystemSchema"), "Seed a system schema.", Some("SeedSystemSchemaRequest"), true, "SeedSystemSchemaReply", base_params.to_vec()) }),
    );
    paths.insert(
        format!("{prefix}/schemas/drop"),
        json!({ "post": post_op(&format!("{id_prefix}DropSchema"), "Drop a schema or all schemas owned by an app.", Some("DropSchemaRequest"), true, "DropSchemaReply", base_params.to_vec()) }),
    );
    paths.insert(
        format!("{prefix}/admin/shed"),
        json!({ "post": post_op(&format!("{id_prefix}AdminShed"), "Run immediate retention shedding.", None, false, "AdminShedReply", base_params.to_vec()) }),
    );
    paths.insert(
        format!("{prefix}/db/schemas"),
        json!({ "get": get_op(&format!("{id_prefix}DbSchemas"), "Report physical schema storage statistics.", "DbSchemasReply", base_params.to_vec()) }),
    );
    paths.insert(
        format!("{prefix}/db/flush"),
        json!({ "post": post_op(&format!("{id_prefix}DbFlush"), "Flush pending native storage writes to disk.", None, false, "DbFlushReply", base_params.to_vec()) }),
    );
    paths.insert(
        format!("{prefix}/db/cleanup"),
        json!({
            "get": get_op(&format!("{id_prefix}DbCleanupStatus"), "Read native disk cleanup status.", "DbCleanupReply", base_params.to_vec()),
            "post": post_op(&format!("{id_prefix}DbCleanupRequest"), "Trigger native disk cleanup.", Some("DbCleanupRequest"), false, "DbCleanupReply", base_params.to_vec())
        }),
    );
    paths.insert(
        format!("{prefix}/db/native-status"),
        json!({
            "get": get_op(&format!("{id_prefix}DbNativeStatusGet"), "Read native disk pack status.", "DbNativeStatusReply", base_params.to_vec()),
            "post": post_op(&format!("{id_prefix}DbNativeStatusPost"), "Read native disk pack status with optional timing diagnostics.", Some("DbNativeStatusRequest"), false, "DbNativeStatusReply", base_params.to_vec())
        }),
    );
    paths.insert(
        format!("{prefix}/db/delete-ledger"),
        json!({ "get": get_op(&format!("{id_prefix}DbDeleteLedger"), "List recent record delete tombstones.", "DbDeleteLedgerReply", schema_params(vec![query_param("limit", "integer", "Max entries to return (default and cap 10000).")])) }),
    );
    paths.insert(
        format!("{prefix}/db/schema-retention"),
        json!({ "post": post_op(&format!("{id_prefix}DbSchemaRetention"), "Inspect or update schema TTL retention policy.", Some("DbSchemaRetentionRequest"), true, "DbSchemaRetentionReply", base_params.to_vec()) }),
    );
    paths.insert(
        format!("{prefix}/db/alternate-index"),
        json!({ "post": post_op(&format!("{id_prefix}DbAlternateIndex"), "Check or rebuild alternate-key index rows.", Some("DbAlternateIndexRequest"), true, "DbAlternateIndexReply", base_params.to_vec()) }),
    );
}

/// Build the complete `paths` map for the Tier 2 Owner Socket API.
pub(super) fn owner_paths() -> Value {
    let mut paths = Map::new();
    add_core_paths(&mut paths);
    add_database_control_paths(&mut paths);
    add_store_routes(&mut paths, "/api", "", &[]);
    add_store_routes(
        &mut paths,
        "/api/databases/{database}",
        "database",
        &[db_path_param()],
    );
    Value::Object(paths)
}

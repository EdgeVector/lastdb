//! App schema declarations and catalog synchronization.
//!
//! Each declaration (identified by hash, `definition_id`) is reconciled into the
//! database's live Schema superset (identified by name) via [`merge::reconcile`].

mod merge;
mod retention;

use fold_db::access::AccessContext;
use fold_db::schema::types::DeclarativeSchemaDefinition;
use fold_db::schema::{ManifestRetention, ManifestRetentionPlan};
use serde::Deserialize;
use serde_json::Value;

use self::merge::{reconcile, CallerScope, MergeOutcome};
use self::retention::{
    check_retention, finish_retention, validate_manifest_retention, ManifestRetentionLayout,
};
use super::calling_app::active_app;
use super::reply::{render_typed, HostError};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

struct Proposal {
    namespace: String,
    local_schema_id: String,
    catalog_schema: DeclarativeSchemaDefinition,
    retention: Option<ManifestRetention>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SchemaSyncIntent {
    #[default]
    CatalogSync,
}

/// An app may list any schema in its manifest, not only ones under its own
/// id: schemas are not owned by apps, and a second app that names
/// `brain/Design` must get the definition Brain itself would place. So a
/// name that carries a namespace is declared under that namespace. A bare
/// name is declared under the app's id.
pub fn normalize_app_manifest_schema(
    app_id: &str,
    schema: DeclarativeSchemaDefinition,
) -> Result<DeclarativeSchemaDefinition, String> {
    let namespace = match schema.name.trim().split_once('/') {
        Some((namespace, _)) => namespace.to_owned(),
        None => app_id.to_owned(),
    };
    normalize_proposal("app_id", &namespace, schema, None).map(|p| p.catalog_schema)
}

fn normalize_proposal(
    label: &str,
    namespace: &str,
    mut schema: DeclarativeSchemaDefinition,
    retention: Option<ManifestRetention>,
) -> Result<Proposal, String> {
    let owned = schema.normalize_owned_declaration(label, namespace)?;
    schema.validate().map_err(|e| e.to_string())?;
    Ok(Proposal {
        namespace: owned.namespace,
        local_schema_id: owned.local_schema_id,
        catalog_schema: schema,
        retention,
    })
}

/// Resolve the calling app id for cross-namespace enforcement.
/// On `apps.sock`, `active_app()` is authoritative. On `folddb.sock`, callers
/// such as `lastdb app install` pass `X-LastDB-App` to attribute the installing app.
fn calling_app_id(req: &UdsRequest) -> Option<String> {
    if let Some(app) = active_app() {
        return Some(app.app.clone());
    }
    req.header(lastdb_api::limits::headers::X_LASTDB_APP)
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

pub(in crate::exec) async fn execute_apps_declare_schema_route(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Req {
        app_id: String,
        schema: DeclarativeSchemaDefinition,
        #[serde(default)]
        intent: SchemaSyncIntent,
        #[serde(default)]
        retention: Option<ManifestRetention>,
    }
    let res = async {
        let mut raw = serde_json::from_slice::<Value>(&req.body).map_err(|e| {
            HostError::new(400, format!("invalid /api/apps/declare-schema body: {e}"))
        })?;
        if raw.pointer("/schema/retention").is_some() {
            return Err(HostError::new(
                400,
                "retention must sit beside `schema` in the declare body, not inside it",
            ));
        }
        // Expand field-object manifest syntax and refuse removed named keys
        // before deserializing into the stored declaration shape.
        if let Some(schema) = raw.get_mut("schema") {
            schema_types::expand_manifest_schema(schema).map_err(|e| HostError::new(400, e))?;
        }
        let b: Req = serde_json::from_value(raw).map_err(|e| {
            HostError::new(400, format!("invalid /api/apps/declare-schema body: {e}"))
        })?;
        if let Some(ret) = b.retention {
            ret.ttl().map_err(|e| HostError::new(400, e))?;
        }
        let SchemaSyncIntent::CatalogSync = b.intent;
        let d = normalize_proposal("app_id", &b.app_id, b.schema, b.retention)
            .map_err(|e| HostError::new(400, e))?;
        let caller = calling_app_id(req);
        if let Some(app) = caller
            .as_deref()
            .filter(|app| *app != d.namespace && d.retention.is_some())
        {
            return Err(HostError::new(
                403,
                format!(
                    "app '{app}' may not configure retention on namespace '{}'",
                    d.namespace
                ),
            ));
        }
        dispatch_declare(host, &d, caller.as_deref(), &ctx.user_id).await
    }
    .await;
    render_typed(res, ctx)
}

async fn dispatch_declare(
    host: &Host,
    d: &Proposal,
    caller: Option<&str>,
    user_hash: &str,
) -> Result<lastdb_api::AppDeclareSchemaReply, HostError> {
    let _admitted = crate::prepare_stop::admit().ok_or_else(HostError::upgrading)?;
    fold_db::schema::require_logical_layout(&d.catalog_schema.schema_type)
        .map_err(|e| HostError::new(400, e.to_string()))?;
    let conflict = |e| HostError::new(409, e);
    let layout = validate_manifest_retention(d.retention, &d.catalog_schema).map_err(conflict)?;
    let records = host.records()?;
    let mgr = records.schema_manager();
    let _guard = mgr.lock_schema_writes().await;
    mgr.recover_blocked_schemas().await.map_err(|e| match e {
        fold_db::schema::SchemaError::Blocked(_)
        | fold_db::schema::SchemaError::WriteResourceLimit { .. }
        | fold_db::schema::SchemaError::StorageFull { .. } => HostError::from(e),
        other => HostError::internal(format!("blocked schema recovery failed: {other}")),
    })?;
    Box::pin(declare_locked(host, d, caller, layout, user_hash)).await
}

struct LoadedSchema {
    schema: DeclarativeSchemaDefinition,
    reused: bool,
    checked: Option<(ManifestRetentionPlan, bool)>,
}

async fn declare_locked(
    host: &Host,
    d: &Proposal,
    caller: Option<&str>,
    layout: Option<ManifestRetentionLayout>,
    user_hash: &str,
) -> Result<lastdb_api::AppDeclareSchemaReply, HostError> {
    let conflict = |e| HostError::new(409, e);
    let loaded = load_owned(host, d, caller, layout.as_ref()).await?;
    let def_id = crate::log_sync::schema_id(&loaded.schema).map_err(conflict)?;
    let retention = finish_retention(
        host,
        d,
        &loaded.schema.name,
        layout,
        loaded.checked.as_ref(),
    )
    .await
    .map_err(|e| {
        HostError::new(
            409,
            format!("schema declared and bound, but its retention step failed: {e}"),
        )
    })?;
    Ok(lastdb_api::AppDeclareSchemaReply {
        ok: true,
        user_hash: user_hash.to_owned(),
        app_id: d.namespace.clone(),
        namespace: d.namespace.clone(),
        schema: d.local_schema_id.clone(),
        schema_name: d.local_schema_id.clone(),
        descriptive_name: loaded.schema.descriptive_name.clone(),
        canonical: loaded.schema.name.clone(),
        identity_hash: loaded.schema.identity_hash.clone(),
        definition_id: def_id.as_str().to_owned(),
        resolution: if loaded.reused {
            lastdb_api::DeclareResolution::Reuse
        } else {
            lastdb_api::DeclareResolution::Register
        },
        bind_eligible: true,
        retention,
    })
}

async fn load_owned(
    host: &Host,
    d: &Proposal,
    caller: Option<&str>,
    layout: Option<&ManifestRetentionLayout>,
) -> Result<LoadedSchema, HostError> {
    let outcome =
        {
            let scope = caller.filter(|app| *app != d.namespace).map_or(
                CallerScope::OwnerOrNamespace,
                |app| CallerScope::CrossNamespace {
                    caller: app,
                    namespace: d.namespace.as_str(),
                },
            );
            reconcile(host, &d.local_schema_id, &d.catalog_schema, &scope)?
        };
    let runtime = outcome.schema().name.as_str();
    let checked = match layout {
        Some(lay) => Some(
            check_retention(host, d, runtime, lay.ttl_seconds, lay.range_keyed)
                .await
                .map_err(|e| HostError::new(409, e))?,
        ),
        None => None,
    };
    let schema = match outcome {
        MergeOutcome::Reuse(schema) => {
            return Ok(LoadedSchema {
                schema: *schema,
                reused: true,
                checked,
            });
        }
        MergeOutcome::New(schema) | MergeOutcome::Update(schema) => *schema,
    };
    let conflict = |e: String| HostError::new(409, e);
    schema.validate().map_err(|e| conflict(e.to_string()))?;
    schema.validate_owned_schema().map_err(conflict)?;
    host.records()?
        .schema_manager()
        .load_schema_internal(schema.clone())
        .await
        .map_err(|e| HostError::new(409, e.to_string()))?;
    crate::log_sync::wake_loop(&host.active_database_id());
    Ok(LoadedSchema {
        schema,
        reused: false,
        checked,
    })
}

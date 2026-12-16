//! App schema declarations and catalog synchronization.
//!
//! Each declaration (identified by hash, `definition_id`) is reconciled into the
//! database's live Schema superset (identified by name) via [`merge::reconcile`].

mod merge;
mod retention;

use fold_db::schema::types::DeclarativeSchemaDefinition;
use fold_db::schema::{ManifestRetention, ManifestRetentionPlan};
use lastdb_api::{AppDeclareSchemaReply, AppDeclareSchemaRequest, DatabasesRetention, Error};

use self::merge::{reconcile, CallerScope, MergeOutcome};
use self::retention::{
    check_retention, finish_retention, validate_manifest_retention, ManifestRetentionLayout,
};
use super::calling_app::active_app;
use super::reply::HostError;
use crate::host::Host;

struct Proposal {
    namespace: String,
    local_schema_id: String,
    catalog_schema: DeclarativeSchemaDefinition,
    retention: Option<ManifestRetention>,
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
/// On `apps.sock`, `active_app()` is authoritative. On `owner.sock`, callers
/// such as `lastdb app install` pass `X-LastDB-App` to attribute the installing app.
fn calling_app_id(header: Option<&str>) -> Option<String> {
    if let Some(app) = active_app() {
        return Some(app.app.clone());
    }
    header
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

fn manifest_retention(retention: &DatabasesRetention) -> Result<ManifestRetention, HostError> {
    Ok(ManifestRetention {
        ttl_days: retention.ttl_days,
        ttl_seconds: retention.ttl_ms.map(whole_seconds).transpose()?,
        confirm_expire_existing: retention.confirm_expire_existing,
    })
}

/// A retention TTL of the API, in milliseconds, as the whole seconds the store keeps.
pub(in crate::exec) fn whole_seconds(ttl_ms: u64) -> Result<u64, HostError> {
    if ttl_ms.is_multiple_of(1000) {
        Ok(ttl_ms / 1000)
    } else {
        Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            format!("ttl_ms {ttl_ms} is not a whole number of seconds"),
        ))
    }
}

/// `POST /api/v2/apps/declare-schema`: declare one schema of an app in the database the request
/// runs in. `caller` is the `X-LastDB-App` header of an owner-socket call.
pub(in crate::exec) async fn declare(
    request: AppDeclareSchemaRequest,
    caller: Option<&str>,
    host: &Host,
) -> Result<AppDeclareSchemaReply, Error> {
    let retention = request
        .retention
        .as_ref()
        .map(manifest_retention)
        .transpose()?;
    if let Some(ret) = retention {
        ret.ttl()
            .map_err(|e| HostError::new(lastdb_api::ErrorCode::InvalidRequest, e))?;
    }
    let schema = schema_types::DeclarativeSchemaDefinition::from_declared(request.schema)
        .map(DeclarativeSchemaDefinition::from)
        .map_err(|e| {
            HostError::new(
                lastdb_api::ErrorCode::InvalidRequest,
                format!("invalid /api/v2/apps/declare-schema body: {e}"),
            )
        })?;
    let d = normalize_proposal("app_id", &request.app_id, schema, retention)
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::InvalidRequest, e))?;
    let caller = calling_app_id(caller);
    if let Some(app) = caller
        .as_deref()
        .filter(|app| *app != d.namespace && d.retention.is_some())
    {
        return Err(HostError::new(
            lastdb_api::ErrorCode::PermissionDenied,
            format!(
                "app '{app}' may not configure retention on namespace '{}'",
                d.namespace
            ),
        )
        .into());
    }
    Ok(dispatch_declare(host, &d, caller.as_deref()).await?)
}

async fn dispatch_declare(
    host: &Host,
    d: &Proposal,
    caller: Option<&str>,
) -> Result<lastdb_api::AppDeclareSchemaReply, HostError> {
    let _admitted = crate::prepare_stop::admit().ok_or_else(HostError::upgrading)?;
    HostError::refuse_paused(host, &host.active_database_id()).await?;
    fold_db::schema::require_logical_layout(&d.catalog_schema.schema_type)
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::InvalidRequest, e.to_string()))?;
    let conflict = |e| HostError::new(lastdb_api::ErrorCode::Conflict, e);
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
    Box::pin(declare_locked(host, d, caller, layout)).await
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
) -> Result<lastdb_api::AppDeclareSchemaReply, HostError> {
    let conflict = |e| HostError::new(lastdb_api::ErrorCode::Conflict, e);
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
            lastdb_api::ErrorCode::Conflict,
            format!("schema declared and bound, but its retention step failed: {e}"),
        )
    })?;
    Ok(lastdb_api::AppDeclareSchemaReply {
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
                .map_err(|e| HostError::new(lastdb_api::ErrorCode::Conflict, e))?,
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
    let conflict = |e: String| HostError::new(lastdb_api::ErrorCode::Conflict, e);
    schema.validate().map_err(|e| conflict(e.to_string()))?;
    schema.validate_owned_schema().map_err(conflict)?;
    host.records()?
        .schema_manager()
        .load_schema_internal(schema.clone())
        .await
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::Conflict, e.to_string()))?;
    crate::log_sync::wake_loop(&host.active_database_id());
    Ok(LoadedSchema {
        schema,
        reused: false,
        checked,
    })
}

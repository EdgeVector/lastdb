//! App schema declarations and catalog synchronization.

mod retention;

use std::collections::HashMap;

use fold_db::access::AccessContext;
use fold_db::schema::types::DeclarativeSchemaDefinition;
use fold_db::schema::{ManifestRetention, ManifestRetentionPlan};
use serde::Deserialize;
use serde_json::Value;

use self::retention::{
    check_retention, finish_retention, validate_manifest_retention, ManifestRetentionLayout,
};
use super::reply::{render_typed, HostError};
use super::schema_routes::check_owned_local;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

static DECLARE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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
        dispatch_declare(host, &d, &ctx.user_id).await
    }
    .await;
    render_typed(res, ctx)
}

async fn dispatch_declare(
    host: &Host,
    d: &Proposal,
    user_hash: &str,
) -> Result<lastdb_api::AppDeclareSchemaReply, HostError> {
    fold_db::schema::require_logical_layout(&d.catalog_schema.schema_type)
        .map_err(|e| HostError::new(400, e.to_string()))?;
    let conflict = |e| HostError::new(409, e);
    let layout = validate_manifest_retention(d.retention, &d.catalog_schema).map_err(conflict)?;
    let _guard = DECLARE_LOCK.lock().await;
    Box::pin(declare_locked(host, d, layout, user_hash)).await
}

async fn declare_locked(
    host: &Host,
    d: &Proposal,
    layout: Option<ManifestRetentionLayout>,
    user_hash: &str,
) -> Result<lastdb_api::AppDeclareSchemaReply, HostError> {
    let conflict = |e| HostError::new(409, e);
    let (runtime, reused, checked) = load_owned(host, d, layout.as_ref())
        .await
        .map_err(conflict)?;
    let def_id = crate::log_sync::schema_id(&d.catalog_schema).map_err(conflict)?;
    let retention = finish_retention(host, d, &runtime, layout, checked.as_ref())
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
        descriptive_name: d.catalog_schema.descriptive_name.clone(),
        canonical: runtime,
        identity_hash: d.catalog_schema.identity_hash.clone(),
        definition_id: def_id.as_str().to_owned(),
        resolution: if reused {
            lastdb_api::DeclareResolution::Reuse
        } else {
            lastdb_api::DeclareResolution::Register
        },
        bind_eligible: true,
        retention,
    })
}

fn copy_missing<V: Clone>(dst: &mut HashMap<String, V>, src: &HashMap<String, V>, f: &str) {
    if let Some(v) = src.get(f) {
        dst.entry(f.to_string()).or_insert_with(|| v.clone());
    }
}

async fn load_owned(
    host: &Host,
    d: &Proposal,
    layout: Option<&ManifestRetentionLayout>,
) -> Result<(String, bool, Option<(ManifestRetentionPlan, bool)>), String> {
    let installed = check_owned_local(host, &d.local_schema_id, &d.catalog_schema)?;
    let inst = installed.as_ref().map(|(s, _)| s);
    let runtime = inst.map_or(d.local_schema_id.as_str(), |s| s.name.as_str());
    let checked = match layout {
        Some(lay) => {
            Some(check_retention(host, d, runtime, lay.ttl_seconds, lay.range_keyed).await?)
        }
        None => None,
    };
    if let Some((schema, false)) = &installed {
        return Ok((schema.name.clone(), true, checked));
    }
    let mut s = d.catalog_schema.clone();
    s.field_hashes.clear();
    if let Some(i) = inst {
        for f in s.fields.clone().unwrap_or_default() {
            if i.field_types.get(&f) == s.field_types.get(&f)
                && i.field_descriptions.get(&f) == s.field_descriptions.get(&f)
                && s.field_versions
                    .get(&f)
                    .is_none_or(|v| i.field_versions.get(&f) == Some(v))
            {
                copy_missing(&mut s.field_versions, &i.field_versions, &f);
                copy_missing(&mut s.field_hashes, &i.field_hashes, &f);
                copy_missing(&mut s.field_declarations, &i.field_declarations, &f);
                copy_missing(&mut s.field_classifications, &i.field_classifications, &f);
                copy_missing(
                    &mut s.field_interest_categories,
                    &i.field_interest_categories,
                    &f,
                );
            }
        }
        s.name.clone_from(&i.name);
    }
    s.ensure_field_hashes();
    s.validate().map_err(|e| e.to_string())?;
    s.validate_owned_schema()?;
    host.records()?
        .schema_manager()
        .load_schema_internal(s)
        .await
        .map_err(|e| e.to_string())?;
    Ok((
        runtime.to_string(),
        inst.is_some_and(|i| i.identity_hash == d.catalog_schema.identity_hash),
        checked,
    ))
}

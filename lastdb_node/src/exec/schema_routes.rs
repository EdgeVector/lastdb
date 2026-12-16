//! Schema catalog listing, lookup, and drop routes. Name resolution is in `schema_names`.

use fold_db::access::AccessContext;
use fold_db::schema::types::Schema;
use fold_db::schema::SchemaState;
use lastdb_api::{
    DropSchemaReply, DropSchemaRequest, Error, ListSchemasQuery, SchemaDetailReply, SchemaListRow,
    SchemasListReply,
};

use super::reply::HostError;
pub(in crate::exec) use super::schema_names::resolve_schema_name;
use crate::host::Host;

fn note_schema_read(host: &Host) {
    if host.note_active_read() {
        crate::log_sync::wake_for_read();
    }
}

fn api_state(state: SchemaState) -> lastdb_api::SchemaState {
    match state {
        SchemaState::Available => lastdb_api::SchemaState::Available,
        SchemaState::Blocked => lastdb_api::SchemaState::Blocked,
    }
}

/// One listing row. Without `include_full` only the identifying fields of the definition are
/// sent; with it, every field of the stored definition.
fn list_row(schema: &Schema, state: SchemaState, full: bool) -> SchemaListRow {
    let definition = schema.to_definition();
    let field_keys =
        (full && !definition.field_keys.is_empty()).then(|| Some(definition.field_keys.clone()));
    let mut row = SchemaListRow {
        name: definition.name,
        descriptive_name: definition.descriptive_name,
        purpose_statement: definition.purpose_statement,
        schema_type: definition.schema_type,
        record_keys: definition.record_keys,
        file_required: false,
        fields: definition.fields,
        field_classifications: std::collections::BTreeMap::default(),
        field_descriptions: std::collections::BTreeMap::default(),
        field_interest_categories: std::collections::BTreeMap::default(),
        field_types: std::collections::BTreeMap::default(),
        field_hashes: std::collections::BTreeMap::default(),
        field_versions: std::collections::BTreeMap::default(),
        field_declarations: std::collections::BTreeMap::default(),
        identity_hash: definition.identity_hash,
        identity_hash_algo_version: None,
        owner_app_id: definition.owner_app_id,
        field_keys,
        state: api_state(state),
        definition_id: None,
        definition: None,
        key_states: None,
    };
    if full {
        row.file_required = definition.file_required;
        row.field_classifications = definition.field_classifications;
        row.field_descriptions = definition.field_descriptions;
        row.field_interest_categories = definition.field_interest_categories;
        row.field_types = definition.field_types;
        row.field_hashes = definition.field_hashes;
        row.field_versions = definition.field_versions;
        row.field_declarations = definition.field_declarations;
        row.identity_hash_algo_version = definition.identity_hash_algo_version;
    }
    row
}

/// `GET /api/v2/schemas`: the schemas that are not blocked, in the database the request runs in.
pub(in crate::exec) fn list_schemas(
    query: &ListSchemasQuery,
    ctx: &AccessContext,
    host: &Host,
) -> Result<SchemasListReply, Error> {
    let full = query.include_full.unwrap_or(false);
    let ids = query.include_definition_ids.unwrap_or(false);
    let defs = query.include_definitions.unwrap_or(false);
    let store = host.records().map_err(HostError::from)?;
    let mgr = store.schema_manager();
    note_schema_read(host);
    let entries = mgr
        .get_schemas_with_states()
        .map_err(|e| HostError::internal(format!("schema listing failed: {e}")))?;
    let rows: Vec<SchemaListRow> = entries
        .iter()
        .filter(|entry| entry.state != SchemaState::Blocked)
        .map(|entry| {
            let schema = &entry.schema;
            let mut row = list_row(schema, entry.state, full);
            if ids {
                row.definition_id = Some(
                    crate::log_sync::schema_id(schema)
                        .ok()
                        .map(|id| id.as_str().to_owned()),
                );
                // The marks are not part of the id: an installer compares them beside it.
                row.field_keys = Some(Some(schema.field_keys.clone()));
            }
            if defs {
                // The wire form `schema.to_wire()`, the bytes `PortableSchemaId::from_catalog`
                // hashes. The listing row is not that form.
                row.definition = Some(Some(schema.to_wire().to_definition()));
            }
            let key_states = super::key_states::of(&store, schema);
            row.key_states = (!key_states.is_empty()).then_some(key_states);
            row
        })
        .collect();
    let newer = mgr.schemas_with_newer_identity_algo().unwrap_or_default();
    Ok(SchemasListReply {
        next_cursor: None,
        ok: true,
        user_hash: ctx.user_id.clone(),
        count: rows.len(),
        schemas: rows,
        ready: true,
        counts_included: false,
        full_included: full,
        identity_algo_version: schema_types::IDENTITY_HASH_ALGO_VERSION,
        newer_identity_algo_count: newer.len(),
        newer_identity_algo_schemas: newer,
    })
}

/// `GET /api/v2/schema/{name}`: one stored definition with its state and the state of its keys.
pub(in crate::exec) fn get_schema(
    name: &str,
    ctx: &AccessContext,
    host: &Host,
) -> Result<SchemaDetailReply, Error> {
    if name.is_empty() {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "the schema name is required",
        )
        .into());
    }
    let store = host.records().map_err(HostError::from)?;
    let mgr = store.schema_manager();
    note_schema_read(host);
    let nf = || {
        HostError::new(
            lastdb_api::ErrorCode::NotFound,
            format!("Schema not found: {name}"),
        )
    };
    let canonical = resolve_schema_name(host, name)?.ok_or_else(nf)?;
    let schema = mgr
        .get_schema_metadata(&canonical)
        .map_err(|e| HostError::internal(e.to_string()))?
        .ok_or_else(nf)?;
    let state = mgr
        .get_schema_states()
        .ok()
        .and_then(|m| m.get(&canonical).copied())
        .unwrap_or_default();
    let key_states = super::key_states::of(&store, &schema);
    let d = schema.to_definition();
    Ok(SchemaDetailReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        schema: lastdb_api::SchemaWithState {
            name: d.name,
            descriptive_name: d.descriptive_name,
            purpose_statement: d.purpose_statement,
            schema_type: d.schema_type,
            record_keys: d.record_keys,
            file_required: d.file_required,
            fields: d.fields,
            field_classifications: d.field_classifications,
            field_descriptions: d.field_descriptions,
            field_interest_categories: d.field_interest_categories,
            field_types: d.field_types,
            field_hashes: d.field_hashes,
            field_versions: d.field_versions,
            field_declarations: d.field_declarations,
            identity_hash: d.identity_hash,
            identity_hash_algo_version: d.identity_hash_algo_version,
            owner_app_id: d.owner_app_id,
            field_keys: d.field_keys,
            state: api_state(state),
        },
        key_states,
    })
}

/// `POST /api/v2/schemas/drop`.
pub(in crate::exec) async fn drop_schema(
    request: DropSchemaRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<DropSchemaReply, Error> {
    Ok(drop_schema_inner(request, ctx, host).await?)
}

fn map_drop_error(error: fold_db::schema::SchemaError) -> HostError {
    match error {
        fold_db::schema::SchemaError::Blocked(_)
        | fold_db::schema::SchemaError::WriteResourceLimit { .. }
        | fold_db::schema::SchemaError::StorageFull { .. } => HostError::from(error),
        other => HostError::internal(format!("schema drop failed: {other}")),
    }
}

async fn drop_schema_inner(
    b: DropSchemaRequest,
    ctx: &AccessContext,
    host: &Host,
) -> Result<DropSchemaReply, HostError> {
    let (schema, app, must_exist) = match &b {
        DropSchemaRequest::Schema(by_name) => (by_name.schema.trim(), "", by_name.must_exist),
        DropSchemaRequest::OwnerApp(of_app) => ("", of_app.owner_app.trim(), of_app.must_exist),
    };
    if schema.is_empty() == app.is_empty() {
        return Err(HostError::new(
            lastdb_api::ErrorCode::InvalidRequest,
            "pass exactly one of schema or owner_app, not empty",
        ));
    }
    let admitted = crate::prepare_stop::admit().ok_or_else(HostError::upgrading)?;
    HostError::refuse_paused(host, &host.active_database_id()).await?;
    let records = host.records()?;
    let mgr = records.schema_manager();
    let write_guard = mgr.lock_schema_writes_owned().await;
    if !app.is_empty() {
        let names = mgr
            .schema_names_owned_by(app)
            .map_err(|_| HostError::internal("schema drop failed"))?;
        let mut dropped = if names.is_empty() {
            Vec::new()
        } else {
            mgr.drop_schemas_locked(names, write_guard, Some(Box::new(admitted)))
                .await
                .map_err(map_drop_error)?
        };
        dropped.sort();
        if !dropped.is_empty() {
            crate::log_sync::wake_loop(&host.active_database_id());
        }
        if must_exist && dropped.is_empty() {
            return Err(HostError::new(
                lastdb_api::ErrorCode::NotFound,
                format!("no installed schema is owned by '{app}'"),
            ));
        }
        return Ok(DropSchemaReply {
            ok: true,
            user_hash: ctx.user_id.clone(),
            existed: !dropped.is_empty(),
            dropped,
            owner_app: Some(app.to_owned()),
            schema: None,
        });
    }
    let target = resolve_schema_name(host, schema)
        .or_else(|e| blocked_drop_target(host, schema, &e).map(Some).ok_or(e))?;
    let (canonical, existed) = if let Some(c) = target {
        let dropped = mgr
            .drop_schemas_locked(vec![c.clone()], write_guard, Some(Box::new(admitted)))
            .await
            .map_err(map_drop_error)?;
        (c, !dropped.is_empty())
    } else {
        (schema.to_string(), false)
    };
    if existed {
        crate::log_sync::wake_loop(&host.active_database_id());
    }
    if must_exist && !existed {
        return Err(HostError::new(
            lastdb_api::ErrorCode::NotFound,
            format!("no schema is installed under '{canonical}'"),
        ));
    }
    let dropped: Vec<String> = existed.then(|| canonical.clone()).into_iter().collect();
    Ok(DropSchemaReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        dropped,
        existed,
        owner_app: None,
        schema: Some(canonical),
    })
}

fn blocked_drop_target(host: &Host, requested: &str, error: &HostError) -> Option<String> {
    matches!(error.status(), 400 | 503).then_some(())?;
    let schemas = host
        .records()
        .ok()?
        .schema_manager()
        .get_schemas_with_states()
        .ok()?;
    let mut blocked = schemas.into_iter().filter(|e| {
        e.state == SchemaState::Blocked
            && (e.schema.descriptive_name.as_deref() == Some(requested)
                || e.schema.identity_hash.as_deref() == Some(requested))
    });
    let first = blocked.next()?;
    blocked.next().is_none().then(|| first.schema.name.clone())
}

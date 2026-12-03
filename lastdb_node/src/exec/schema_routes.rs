//! Schema catalog listing, lookup, alias resolution, compatibility check, seed, and drop routes.

use std::collections::{BTreeSet, HashSet};

use fold_db::access::AccessContext;
use fold_db::schema::types::{FieldValueType, Schema};
use fold_db::schema::{SchemaState, SchemaWithState};
use lastdb_api::{DropSchemaReply, DropSchemaRequest, SchemaDetailReply, SchemasListReply};
use serde::Serialize;
use serde_json::{json, Value};

use super::reply::{content_free, error_response, json_ok, render_err, render_typed, HostError};
use super::wire::{query_flag, schema_name_from_target};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};

const BREAKING_CHANGE: &str = "this declaration changes an existing field, or the key of an installed schema, or changes its keys without every installed field; declare a new schema name and copy the records explicitly";

fn annotate<T: Serialize>(schemas: impl IntoIterator<Item = T>) -> Option<Vec<Value>> {
    schemas
        .into_iter()
        .map(|s| {
            let mut row = serde_json::to_value(s).ok()?;
            let obj = row.as_object_mut()?;
            obj.insert("record_count".into(), Value::Null);
            obj.insert("has_data".into(), Value::Null);
            Some(row)
        })
        .collect()
}

pub(in crate::exec) fn list_schemas(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    if query_flag(&req.target, "include_counts") {
        return error_response(400, "schema listing does not count records", ctx);
    }
    let full = query_flag(&req.target, "include_full");
    let mgr = match host.records() {
        Ok(records) => records.schema_manager(),
        Err(unavailable) => return render_err(&unavailable.into(), ctx),
    };
    let rows = if full {
        mgr.get_schemas_with_states()
            .ok()
            .and_then(|s| annotate(s.into_iter().filter(|e| e.state != SchemaState::Blocked)))
    } else {
        mgr.get_active_schema_list_entries_with_states()
            .ok()
            .and_then(annotate)
    };
    let Some(rows) = rows else {
        return content_free(500, "Internal Server Error");
    };
    // `include_definitions` is the wire form `schema.to_wire()`, the bytes
    // `PortableSchemaId::from_catalog` hashes. The list entry is not that form.
    let Some(rows) = attach_wire(&req.target, host, rows) else {
        return content_free(500, "Internal Server Error");
    };
    let rows = super::key_states::attach(host, rows);
    let newer = mgr.schemas_with_newer_identity_algo().unwrap_or_default();
    json_ok(&SchemasListReply {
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

fn attach_wire(target: &str, host: &Host, mut rows: Vec<Value>) -> Option<Vec<Value>> {
    let ids = query_flag(target, "include_definition_ids");
    let defs = query_flag(target, "include_definitions");
    if !ids && !defs {
        return Some(rows);
    }
    let schemas = host.records().ok()?.schema_manager().get_schemas().ok()?;
    for row in &mut rows {
        let schema = row
            .get("name")
            .and_then(Value::as_str)
            .and_then(|name| schemas.get(name));
        if ids {
            let id = schema.and_then(|schema| crate::log_sync::schema_id(schema).ok());
            row["definition_id"] = json!(id);
            // The marks are not part of the id: an installer compares them beside it.
            row["field_keys"] = json!(schema.map(|schema| &schema.field_keys));
        }
        if defs {
            row["definition"] = schema.map_or(Value::Null, |schema| {
                serde_json::to_value(schema.to_wire()).unwrap_or(Value::Null)
            });
        }
    }
    Some(rows)
}

fn get_schema_value(host: &Host, name: &str) -> Result<Value, HostError> {
    let mgr = host.records()?.schema_manager();
    let nf = || HostError::new(404, format!("Schema not found: {name}"));
    let c = resolve_schema_name(host, name)?.ok_or_else(nf)?;
    let s = mgr
        .get_schema_metadata(&c)
        .map_err(|e| HostError::internal(e.to_string()))?
        .ok_or_else(nf)?;
    let st = mgr
        .get_schema_states()
        .ok()
        .and_then(|m| m.get(&c).copied())
        .unwrap_or_default();
    serde_json::to_value(SchemaWithState::new(s, st))
        .map_err(|e| HostError::internal(e.to_string()))
}

pub(in crate::exec) fn get_schema(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let Some(name) = schema_name_from_target(&req.target) else {
        return content_free(400, "Bad Request");
    };
    let found = get_schema_value(host, &name).map(|schema| SchemaDetailReply {
        ok: true,
        user_hash: ctx.user_id.clone(),
        key_states: super::key_states::of_schema(host, &schema),
        schema,
    });
    render_typed(found, ctx)
}

pub(in crate::exec) async fn drop_schema(
    req: &UdsRequest,
    ctx: &AccessContext,
    host: &Host,
) -> UdsResponse {
    let res = async {
        let b: DropSchemaRequest = serde_json::from_slice(&req.body)
            .map_err(|_| HostError::new(400, "invalid /api/schemas/drop body"))?;
        let (schema, app) = (b.schema.trim(), b.owner_app.trim());
        if schema.is_empty() == app.is_empty() {
            return Err(HostError::new(
                400,
                "pass exactly one of schema or owner_app",
            ));
        }
        let mgr = host.records()?.schema_manager();
        let drop_err = |e| HostError::internal(format!("schema drop failed: {e}"));
        if !app.is_empty() {
            let names = mgr
                .schema_names_owned_by(app)
                .map_err(|_| HostError::internal("schema drop failed"))?;
            let mut dropped = Vec::new();
            for n in names {
                if mgr.drop_schema(&n).await.map_err(drop_err)? {
                    dropped.push(n);
                }
            }
            dropped.sort();
            if b.must_exist && dropped.is_empty() {
                return Err(HostError::new(
                    404,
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
        let (canonical, existed) = match target {
            Some(c) => {
                let ex = mgr.drop_schema(&c).await.map_err(drop_err)?;
                (c, ex)
            }
            None => (schema.to_string(), false),
        };
        if b.must_exist && !existed {
            return Err(HostError::new(
                404,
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
    .await;
    render_typed(res, ctx)
}

fn blocked_drop_target(host: &Host, requested: &str, error: &HostError) -> Option<String> {
    (error.status == 400).then_some(())?;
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

pub(in crate::exec) fn resolve_schema_name(
    host: &Host,
    name: &str,
) -> Result<Option<String>, HostError> {
    let mgr = host.records()?.schema_manager();
    let has = |n: &str| {
        mgr.get_schema_metadata(n)
            .map(|s| s.is_some())
            .map_err(|e| HostError::internal(e.to_string()))
    };
    if has(name)? {
        return Ok(Some(name.to_string()));
    }
    let schemas = mgr
        .get_schemas_with_states()
        .map_err(|e| HostError::internal(e.to_string()))?;
    if let Some(c) = resolve_exact_alias(name, &schemas)? {
        return Ok(Some(c));
    }
    let trimmed = name.trim();
    if trimmed != name && !trimmed.is_empty() && has(trimmed)? {
        return Ok(Some(trimmed.to_string()));
    }
    resolve_folded(trimmed, &schemas)
}

fn resolve_folded(t: &str, schemas: &[SchemaWithState]) -> Result<Option<String>, HostError> {
    if t.is_empty() {
        return Ok(None);
    }
    let f = t.to_lowercase();
    resolve_matches(
        t,
        schemas.iter().filter(|e| {
            e.schema
                .descriptive_name
                .as_deref()
                .is_some_and(|v| v.to_lowercase() == f)
        }),
    )
}

fn resolve_exact_alias(
    req: &str,
    schemas: &[SchemaWithState],
) -> Result<Option<String>, HostError> {
    let split = req
        .split_once('/')
        .filter(|(o, l)| !o.is_empty() && !l.is_empty());
    for kind in [0u8, 1, 2] {
        if kind == 1 && split.is_none() {
            continue;
        }
        let iter = schemas.iter().filter(|e| match kind {
            0 => e.schema.identity_hash.as_deref() == Some(req),
            1 => split.is_some_and(|(o, l)| {
                e.schema.owner_app_id.as_deref() == Some(o)
                    && (e.schema.name == l || e.schema.descriptive_name.as_deref() == Some(l))
            }),
            _ => e.schema.descriptive_name.as_deref() == Some(req),
        });
        if let Some(c) = resolve_matches(req, iter)? {
            return Ok(Some(c));
        }
    }
    Ok(None)
}

fn resolve_matches<'a>(
    req: &str,
    matches: impl Iterator<Item = &'a SchemaWithState>,
) -> Result<Option<String>, HostError> {
    let (mut blocked, mut seen, mut cands) = (false, HashSet::new(), Vec::<&Schema>::new());
    for entry in matches {
        if entry.state == SchemaState::Blocked {
            blocked = true;
        } else if seen.insert(entry.schema.name.as_str()) {
            cands.push(&entry.schema);
        }
    }
    let names: HashSet<&str> = cands.iter().map(|s| s.name.as_str()).collect();
    cands.retain(|s| {
        s.name
            .split_once(':')
            .is_none_or(|(_, b)| !names.contains(b))
    });
    match cands.len() {
        0 if blocked => Err(HostError::new(
            400,
            format!("Schema '{req}' is blocked and cannot be queried or mutated"),
        )),
        0 => Ok(None),
        1 => Ok(Some(cands[0].name.clone())),
        _ => {
            cands.sort_by(|a, b| a.name.cmp(&b.name));
            let details = cands
                .iter()
                .map(|s| {
                    format!(
                        "canonical={} descriptive_name={} owner_app_id={}",
                        s.name,
                        s.descriptive_name.as_deref().unwrap_or("<none>"),
                        s.owner_app_id.as_deref().unwrap_or("<none>"),
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            Err(HostError::new(
                409,
                format!("descriptive_name '{req}' is ambiguous; pin the schema by canonical name. Candidates: {details}. Example: lastdb get <canonical-name> --key-hash <hash>"),
            ))
        }
    }
}

pub(super) fn check_owned_local(
    host: &Host,
    local_id: &str,
    p: &Schema,
) -> Result<Option<(Schema, bool)>, String> {
    p.validate_owned_schema()?;
    fn fset(s: &Schema) -> BTreeSet<&str> {
        s.fields.iter().flatten().map(String::as_str).collect()
    }
    let schemas = host
        .records()?
        .schema_manager()
        .get_schemas()
        .map_err(|e| e.to_string())?;
    let mut inst = None;
    for s in schemas.values() {
        if !(s.name == local_id
            || s.identity_hash == p.identity_hash
            || (s.owner_app_id == p.owner_app_id && s.descriptive_name == p.descriptive_name))
        {
            continue;
        }
        if s.owner_app_id != p.owner_app_id
            || s.descriptive_name != p.descriptive_name
            || s.schema_type != p.schema_type
            || inst.is_some()
        {
            return Err(BREAKING_CHANGE.into());
        }
        // A mark may be added, changed or removed:
        // LastDB fills or removes the entries of each key that changed.
        s.check_record_keys_update(p)?;
        let keys_added = s.record_keys != p.record_keys || s.field_keys != p.field_keys;
        let (sf, pf) = (fset(s), fset(p));
        let ok = sf.intersection(&pf).all(|f| {
            let (st, pt) = (s.field_types.get(*f), p.field_types.get(*f));
            let retyped = matches!(st, None | Some(FieldValueType::Any))
                && pt.is_some_and(|k| *k != FieldValueType::Any);
            (st == pt || retyped) && s.field_descriptions.get(*f) == p.field_descriptions.get(*f)
        });
        let changed = ok
            .then(|| {
                if sf == pf {
                    (keys_added || s.identity_hash == p.identity_hash).then_some(true)
                } else {
                    sf.is_subset(&pf)
                        .then_some(true)
                        .or_else(|| (pf.is_subset(&sf) && !keys_added).then_some(false))
                }
            })
            .flatten()
            .ok_or(BREAKING_CHANGE)?;
        inst = Some((s.clone(), changed));
    }
    Ok(inst)
}

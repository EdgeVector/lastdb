//! Place each schema an app's signed access block names.
//!
//! For one name: the node already holds that definition, or the manifest
//! entry at the signed commit hashes to the signed id. The node decides
//! whether a later declare is a compatible change. `"*"` names no schema,
//! so it places nothing by itself. When either side is `"*"`, each
//! manifest schema that no side names is placed from that manifest. When
//! neither side is `"*"`, a manifest schema that no side names is not placed.
//! A missing or mismatched manifest definition fails the install.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use app_identity_crypto::{Access, SchemaSet, ALL_SCHEMAS};
use fold_db::schema::types::DeclarativeSchemaDefinition;
use serde_json::Value;

mod definition_id;
pub(crate) use definition_id::portable_id as portable_definition_id;
mod manifest;

struct Pending {
    schema: DeclarativeSchemaDefinition,
    retention: Option<Value>,
}

pub(crate) fn place(
    source: &Path,
    app_id: &str,
    home: &Path,
    access: &Access,
) -> Result<(), String> {
    let wanted = signed_pairs(access)?;
    let wide = side_is_all(&access.read) || side_is_all(&access.write);
    if wanted.is_empty() && !wide {
        return Ok(());
    }
    let indexer = source_is_indexer(source);
    let socket = lastdb_node::lastdb_uds::socket_path(home);
    let (held, marks) = node_definitions(&socket)?;
    let mut loaded = None;
    let mut pending = Vec::new();
    for (name, signed_id) in &wanted {
        if held.get(name).and_then(Option::as_deref) == Some(signed_id.as_str()) {
            pending.extend(remarked(
                &mut loaded,
                source,
                app_id,
                name,
                signed_id,
                &marks,
            ));
            continue;
        }
        let node = node_state(&held, name);
        if let Some(item) =
            resolve_named(&mut loaded, source, app_id, name, signed_id, &node, indexer)?
        {
            pending.push(item);
        }
    }
    if wide {
        let node = (&held, &marks);
        own_schemas(&mut loaded, source, app_id, node, &wanted, &mut pending)?;
    }
    for item in pending {
        post_one(&socket, item)?;
    }
    Ok(())
}

/// A field marked as an alternate key or as sorted is not part of the
/// definition id. So a schema the node holds at the right id is posted again
/// when its marks differ from the manifest's, and only then. A node that
/// reports no marks is left as it is.
fn marks_differ(schema: &DeclarativeSchemaDefinition, held: Option<&Value>) -> bool {
    let wanted = serde_json::to_value(&schema.field_keys).unwrap_or(Value::Null);
    held.is_some_and(|held| !held.is_null() && *held != wanted)
}

/// The manifest entry of a schema the node holds at the signed id, when its marks differ.
fn remarked(
    loaded: &mut Option<manifest::Catalog>,
    source: &Path,
    app_id: &str,
    name: &str,
    signed_id: &str,
    marks: &BTreeMap<String, Value>,
) -> Option<Pending> {
    let catalog = cached_manifest(loaded, source, app_id).ok()?;
    let item = catalog.definition(name, signed_id).ok()?;
    marks_differ(&item.schema, marks.get(name)).then_some(Pending {
        schema: item.schema,
        retention: item.retention,
    })
}

fn side_is_all(side: &SchemaSet) -> bool {
    matches!(side, SchemaSet::All(marker) if marker == ALL_SCHEMAS)
}

/// Manifest schemas that no access side names.
///
/// The listing signs the commit, so the manifest at that commit is the
/// publisher's statement of these schemas. A `"*"` side cannot name them.
/// They are posted as `placed schema <name> from the app's manifest`, with
/// that entry's retention.
///
/// A name the node already holds at this definition stays, and its
/// retention stays. A different definition is posted. The node accepts a
/// compatible change and refuses a breaking one. A refusal fails the
/// install, and the previous version stays active.
fn own_schemas(
    loaded: &mut Option<manifest::Catalog>,
    source: &Path,
    app_id: &str,
    (held, marks): (&BTreeMap<String, Option<String>>, &BTreeMap<String, Value>),
    named: &BTreeMap<String, String>,
    pending: &mut Vec<Pending>,
) -> Result<(), String> {
    let catalog = cached_manifest(loaded, source, app_id)?;
    for item in catalog.unnamed(named)? {
        let name = item.schema.name.clone();
        let id = definition_id::portable_id(&item.schema).map_err(|error| {
            format!("schema '{name}': definition id could not be computed: {error}")
        })?;
        if held.get(&name).and_then(Option::as_deref) == Some(id.as_str())
            && !marks_differ(&item.schema, marks.get(&name))
        {
            continue;
        }
        pending.push(Pending {
            schema: item.schema,
            retention: item.retention,
        });
    }
    Ok(())
}

fn signed_pairs(access: &Access) -> Result<BTreeMap<String, String>, String> {
    let mut pairs = BTreeMap::new();
    for side in [access.read.named(), access.write.named()]
        .into_iter()
        .flatten()
    {
        for (name, id) in side {
            if let Some(previous) = pairs.insert(name.clone(), id.clone()) {
                if previous.as_str() != id.as_str() {
                    return Err(format!(
                        "schema '{name}' is signed to two definition ids ({previous} and {id})"
                    ));
                }
            }
        }
    }
    Ok(pairs)
}

fn node_state(held: &BTreeMap<String, Option<String>>, name: &str) -> String {
    match held.get(name) {
        Some(Some(id)) => format!("the node holds definition {id}"),
        Some(None) => "the node holds this schema with no definition id".to_owned(),
        None => "not on the node".to_owned(),
    }
}

fn resolve_named(
    loaded: &mut Option<manifest::Catalog>,
    source: &Path,
    app_id: &str,
    name: &str,
    signed_id: &str,
    node: &str,
    indexer: bool,
) -> Result<Option<Pending>, String> {
    let catalog = match cached_manifest(loaded, source, app_id) {
        Ok(catalog) => catalog,
        Err(_) if indexer => return Ok(None),
        Err(error) => return Err(not_placed(name, signed_id, node, &error)),
    };
    match catalog.definition(name, signed_id) {
        Ok(item) => Ok(Some(Pending {
            schema: item.schema,
            retention: item.retention,
        })),
        // An indexer may name foreign schemas without declaring them. The
        // owning app places those schemas; this install only registers access.
        Err(_) if indexer => Ok(None),
        Err(manifest) => Err(not_placed(name, signed_id, node, &manifest)),
    }
}

fn source_is_indexer(source: &Path) -> bool {
    let Ok(raw) = std::fs::read(source.join("lastdb-app.json")) else {
        return false;
    };
    let Ok(manifest) = serde_json::from_slice::<Value>(&raw) else {
        return false;
    };
    manifest.get("indexer") == Some(&Value::Bool(true))
}

fn cached_manifest<'a>(
    slot: &'a mut Option<manifest::Catalog>,
    source: &Path,
    app_id: &str,
) -> Result<&'a manifest::Catalog, String> {
    if slot.is_none() {
        *slot = Some(manifest::load(source, app_id)?);
    }
    slot.as_ref()
        .ok_or_else(|| "manifest was not loaded".to_owned())
}

fn not_placed(name: &str, signed_id: &str, node: &str, manifest: &str) -> String {
    format!(
        "schema '{name}' at signed definition {signed_id} was not placed: {node}; manifest: {manifest}"
    )
}

type Held = (BTreeMap<String, Option<String>>, BTreeMap<String, Value>);

/// The definition id and the field marks of each schema the node holds, by name.
fn node_definitions(socket: &Path) -> Result<Held, String> {
    let path = "/api/schemas?include_definition_ids=true";
    let raw = crate::uds_client::get_path_retry(socket, path, Duration::from_secs(30))
        .map_err(|error| format!("cannot read schemas from the node: {error}"))?;
    let held = crate::uds_client::parse_json_response(&raw, "GET /api/schemas")
        .map_err(|error| format!("cannot read schemas from the node: {error}"))?;
    let Some(rows) = held
        .get("data")
        .unwrap_or(&held)
        .get("schemas")
        .and_then(Value::as_array)
    else {
        return Err("cannot read schemas from the node: response has no schemas".into());
    };
    let (mut out, mut marks) = (BTreeMap::new(), BTreeMap::new());
    for row in rows {
        let Some(name) = row.get("name").and_then(Value::as_str) else {
            continue;
        };
        if let Some(held) = row.get("field_keys") {
            marks.insert(name.to_owned(), held.clone());
        }
        let id = row
            .get("definition_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        out.insert(name.to_owned(), id);
    }
    Ok((out, marks))
}

fn post_one(socket: &Path, item: Pending) -> Result<(), String> {
    let name = item.schema.name.clone();
    let namespace = name.split_once('/').map_or("", |(namespace, _)| namespace);
    let mut body = serde_json::json!({ "app_id": namespace, "schema": item.schema });
    if let Some(retention) = item.retention {
        body["retention"] = retention;
    }
    let raw = crate::uds_client::post_json_admin(socket, "/api/apps/declare-schema", &body)
        .map_err(|error| refused(&name, &error))?;
    accept_declare(&name, &raw)?;
    // One line per schema this install placed, on stderr so the JSON on
    // stdout stays whole.
    eprintln!("placed schema {name} from the app's manifest");
    Ok(())
}

fn accept_declare(name: &str, raw: &str) -> Result<(), String> {
    let Err(fallback) =
        crate::uds_client::parse_json_response(raw, "POST /api/apps/declare-schema")
    else {
        return Ok(());
    };
    Err(refused(name, &node_reason(raw).unwrap_or(fallback)))
}

fn node_reason(raw: &str) -> Option<String> {
    let body = raw.split_once("\r\n\r\n")?.1.trim();
    if body.is_empty() {
        return None;
    }
    let Ok(value) = serde_json::from_str::<Value>(body) else {
        return Some(body.to_owned());
    };
    Some(
        value
            .pointer("/error/message")
            .and_then(Value::as_str)
            .or_else(|| value.get("error").and_then(Value::as_str))
            .or_else(|| value.get("message").and_then(Value::as_str))
            .unwrap_or(body)
            .to_owned(),
    )
}

fn refused(name: &str, reason: &str) -> String {
    format!("schema '{name}' was refused: {reason}")
}

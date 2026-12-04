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
    place_at(source, app_id, home, access, "")
}

pub(crate) fn place_installed(
    home: &Path,
    app_id: &str,
    database: &str,
    command: Option<&str>,
) -> Result<(), String> {
    if !lastdb_node::lastdb_uds::valid_selector(database) {
        return Err("invalid database selector".into());
    }
    let current = super::managed::app_root(app_id)?.join("current");
    let receipt = match command {
        Some(command) => super::launch::resolve(app_id, command)?.receipt,
        None => super::managed::receipt(&current)
            .map_err(|error| format!("app '{app_id}' is not installed: {error}"))?,
    };
    let access = receipt
        .listing
        .access
        .as_ref()
        .ok_or_else(|| format!("app '{app_id}' declares no LastDB access"))?;
    let prefix = format!("/api/databases/{database}");
    place_at(&current.join("source"), app_id, home, access, &prefix)
}

fn place_at(
    source: &Path,
    app_id: &str,
    home: &Path,
    access: &Access,
    prefix: &str,
) -> Result<(), String> {
    let wanted = signed_pairs(access)?;
    let wide = side_is_all(&access.read) || side_is_all(&access.write);
    if wanted.is_empty() && !wide {
        return Ok(());
    }
    let socket = lastdb_node::lastdb_uds::socket_path(home);
    let (held, marks) = node_definitions(&socket, prefix)?;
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
        pending.push(resolve_named(
            &mut loaded,
            source,
            app_id,
            name,
            signed_id,
            &node,
        )?);
    }
    if wide {
        let node = (&held, &marks);
        own_schemas(&mut loaded, source, app_id, node, &wanted, &mut pending)?;
    }
    for item in pending {
        post_one(&socket, app_id, prefix, item)?;
    }
    Ok(())
}

fn is_active_mark(mark: &schema_types::field_keys::FieldKey) -> bool {
    !matches!(
        (&mark.alternate_key, mark.sorted),
        (
            Some(schema_types::field_keys::AlternateKeyMark::Flag(false)) | None,
            None
        )
    )
}

/// A field marked as an alternate key or as sorted is not part of the
/// definition id. So a schema the node holds at the right id is posted again
/// when its marks differ from the manifest's, and only then. A node that
/// reports no marks is left as it is.
fn marks_differ(schema: &DeclarativeSchemaDefinition, held: Option<&Value>) -> bool {
    let active: BTreeMap<&String, &schema_types::field_keys::FieldKey> = schema
        .field_keys
        .iter()
        .filter(|(_, mark)| is_active_mark(mark))
        .collect();
    let wanted = serde_json::to_value(active).unwrap_or(Value::Null);
    held.is_some_and(|held| !held.is_null() && *held != wanted)
}

/// For a cross-namespace manifest whose schema definition id matches the node's
/// installed superset, only re-post when the manifest adds a missing active mark
/// or differs on a mark it actually declares — never just because the installed
/// superset holds additional marks from the namespace owner.
fn cross_namespace_marks_need_post(
    schema: &DeclarativeSchemaDefinition,
    held: Option<&Value>,
) -> bool {
    let Some(held_map) = held.and_then(Value::as_object) else {
        return false;
    };
    for (field, mark) in &schema.field_keys {
        if mark.alternate_key.is_none() && mark.sorted.is_none() {
            continue;
        }
        let wanted = serde_json::to_value(mark).unwrap_or(Value::Null);
        let differs = held_map
            .get(field)
            .map_or_else(|| is_active_mark(mark), |existing| *existing != wanted);
        if differs {
            return true;
        }
    }
    false
}

/// The manifest entry of a schema the node holds at the signed id, when its marks
/// need to be reconciled (or when a cross-namespace manifest illegally sets retention).
fn remarked(
    loaded: &mut Option<manifest::Catalog>,
    source: &Path,
    app_id: &str,
    name: &str,
    signed_id: &str,
    marks: &BTreeMap<String, Value>,
) -> Option<Pending> {
    let is_own = name.split_once('/').map(|(ns, _)| ns) == Some(app_id);
    let catalog = cached_manifest(loaded, source, app_id).ok()?;
    let item = catalog.definition(name, signed_id).ok()?;
    let needs_post = if is_own {
        marks_differ(&item.schema, marks.get(name))
    } else {
        item.retention.is_some() || cross_namespace_marks_need_post(&item.schema, marks.get(name))
    };
    needs_post.then_some(Pending {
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
        let is_own = name.split_once('/').map(|(ns, _)| ns) == Some(app_id);
        let id = definition_id::portable_id(&item.schema).map_err(|error| {
            format!("schema '{name}': definition id could not be computed: {error}")
        })?;
        if held.get(&name).and_then(Option::as_deref) == Some(id.as_str())
            && (!is_own || !marks_differ(&item.schema, marks.get(&name)))
        {
            continue;
        }
        if !is_own {
            return Err(refused(
                &name,
                &format!(
                    "app '{app_id}' may not declare or alter schema '{name}' outside namespace '{app_id}/'"
                ),
            ));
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
) -> Result<Pending, String> {
    let catalog = match cached_manifest(loaded, source, app_id) {
        Ok(catalog) => catalog,
        Err(error) => return Err(not_placed(name, signed_id, node, &error)),
    };
    match catalog.definition(name, signed_id) {
        Ok(item) => Ok(Pending {
            schema: item.schema,
            retention: item.retention,
        }),
        Err(manifest) => Err(not_placed(name, signed_id, node, &manifest)),
    }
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
fn node_definitions(socket: &Path, prefix: &str) -> Result<Held, String> {
    let path = if prefix.is_empty() {
        "/api/schemas?include_definition_ids=true".to_owned()
    } else {
        format!("{prefix}/schemas?include_definition_ids=true")
    };
    let raw = crate::uds_client::get_path_retry(socket, &path, Duration::from_secs(30))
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

fn post_one(socket: &Path, app_id: &str, prefix: &str, item: Pending) -> Result<(), String> {
    let name = item.schema.name.clone();
    let namespace = name.split_once('/').map_or("", |(namespace, _)| namespace);
    let mut body = serde_json::json!({ "app_id": namespace, "schema": item.schema });
    if let Some(retention) = item.retention {
        if namespace != app_id {
            return Err(refused(
                &name,
                &format!("app '{app_id}' may not set retention on namespace '{namespace}'"),
            ));
        }
        body["retention"] = retention;
    }
    let path = if prefix.is_empty() {
        "/api/apps/declare-schema".to_owned()
    } else {
        format!("{prefix}/apps/declare-schema")
    };
    let raw = crate::uds_client::post_json_admin_as(socket, &path, &body, Some(app_id))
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

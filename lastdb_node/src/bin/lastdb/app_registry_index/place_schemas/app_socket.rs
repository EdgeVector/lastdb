//! Read held schema definitions and declare schemas via the owner socket or
//! an external per-app capability socket (`POST /v1/x/databases`) when sandboxed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value;

use super::manifest::{node_reason, refused};
use super::Pending;

pub(super) type Held = (BTreeMap<String, Option<String>>, BTreeMap<String, Value>);

pub(super) enum SocketMode {
    Owner(PathBuf),
    App(PathBuf),
}

pub(super) fn node_definitions(
    home: &Path,
    database: Option<&str>,
) -> Result<(SocketMode, Held), String> {
    let ext = crate::app_databases::external_socket(home);
    if crate::app_sandbox::active_or_disabled() {
        if let Some(socket) = ext {
            let held = app_node_definitions(&socket, database)?;
            return Ok((SocketMode::App(socket), held));
        }
    }
    let owner_socket = lastdb_node::lastdb_uds::socket_path(home);
    match owner_node_definitions(&owner_socket, database) {
        Ok(held) => Ok((SocketMode::Owner(owner_socket), held)),
        Err((true, error)) => match ext {
            Some(socket) => {
                let held = app_node_definitions(&socket, database)?;
                Ok((SocketMode::App(socket), held))
            }
            None => Err(format!("cannot read schemas from the node: {error}")),
        },
        Err((false, error)) => Err(format!("cannot read schemas from the node: {error}")),
    }
}

fn owner_node_definitions(
    home_socket: &Path,
    database: Option<&str>,
) -> Result<Held, (bool, String)> {
    let path = match database {
        Some(db) => format!("/api/databases/{db}/schemas?include_definition_ids=true"),
        None => "/api/schemas?include_definition_ids=true".to_owned(),
    };
    let raw = crate::uds_client::get_path_retry(home_socket, &path, Duration::from_secs(30))
        .map_err(|error| {
            let unavailable = error.starts_with("failed to connect to daemon socket:");
            (unavailable, error)
        })?;
    let held = crate::uds_client::parse_json_response(&raw, "GET /api/schemas")
        .map_err(|error| (false, error))?;
    parse_held_schemas(&held).map_err(|error| (false, error))
}

fn app_node_definitions(socket: &Path, database: Option<&str>) -> Result<Held, String> {
    let mut body = serde_json::json!({
        "action": "schemas",
        "include_definition_ids": true,
    });
    if let Some(db) = database {
        body["database"] = Value::String(db.to_owned());
    }
    let held = crate::app_databases::post_databases(
        socket,
        &body,
        Duration::from_secs(30),
        "POST /v1/x/databases",
    )
    .map_err(|error| format!("cannot read schemas from the node: {error}"))?;
    parse_held_schemas(&held).map_err(|error| format!("cannot read schemas from the node: {error}"))
}

fn parse_held_schemas(held: &Value) -> Result<Held, String> {
    let Some(rows) = held
        .get("data")
        .unwrap_or(held)
        .get("schemas")
        .and_then(Value::as_array)
    else {
        return Err("response has no schemas".into());
    };
    let (mut out, mut marks) = (BTreeMap::new(), BTreeMap::new());
    for row in rows {
        let Some(name) = row.get("name").and_then(Value::as_str) else {
            continue;
        };
        if let Some(field_keys) = row.get("field_keys") {
            marks.insert(name.to_owned(), field_keys.clone());
        }
        let id = row
            .get("definition_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        out.insert(name.to_owned(), id);
    }
    Ok((out, marks))
}

pub(super) fn post_one(
    mode: &SocketMode,
    app_id: &str,
    database: Option<&str>,
    item: Pending,
) -> Result<(), String> {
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
    match mode {
        SocketMode::Owner(socket) => {
            let path = match database {
                Some(db) => format!("/api/databases/{db}/apps/declare-schema"),
                None => "/api/apps/declare-schema".to_owned(),
            };
            let raw = crate::uds_client::post_json_admin_as(socket, &path, &body, Some(app_id))
                .map_err(|error| refused(&name, &error))?;
            accept_declare(&name, &raw)?;
        }
        SocketMode::App(socket) => {
            body["action"] = Value::String("declare_schema".to_owned());
            if let Some(db) = database {
                body["database"] = Value::String(db.to_owned());
            }
            crate::app_databases::post_databases(
                socket,
                &body,
                lastdb_node::lastdb_uds::admin_handler_timeout(),
                "POST /v1/x/databases",
            )
            .map_err(|error| refused(&name, &error))?;
        }
    }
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

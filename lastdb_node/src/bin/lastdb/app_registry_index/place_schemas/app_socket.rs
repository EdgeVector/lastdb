//! Read held schema definitions and declare schemas via the owner socket or
//! an external per-app capability socket (`POST /v1/x/databases`) when sandboxed.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use lastdb_api::databases_req::{ActionDeclareSchema, ActionSchemas};
use lastdb_api::limits::headers::X_LASTDB_APP;
use lastdb_api::route::{
    AppsDeclareSchemaRoute, DatabaseAppsDeclareSchemaRoute, DatabaseListSchemasRoute,
    ListSchemasRoute,
};
use lastdb_api::{
    AppDeclareSchemaRequest, DatabaseSelector, DatabasesDeclareRequest, DatabasesReply,
    DatabasesRequest, DatabasesSchemasRequest, ListSchemasQuery, SchemaFieldKey, SchemasListReply,
};

use super::manifest::refused;
use super::Pending;
use crate::uds_client::{describe, Client};

/// The marks of one schema: field name to its alternate-key or sorted mark.
pub(super) type Marks = BTreeMap<String, SchemaFieldKey>;

/// Schema name to its held definition id, and schema name to its held marks. A schema the
/// node reports no marks for has no entry in the marks map.
pub(super) type Held = (BTreeMap<String, Option<String>>, BTreeMap<String, Marks>);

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

/// The held schemas on the owner socket. The flag says the socket did not answer at all.
fn owner_node_definitions(
    home_socket: &Path,
    database: Option<&str>,
) -> Result<Held, (bool, String)> {
    let client = Client::at(home_socket).timeout(Duration::from_secs(30));
    if !client.reachable() {
        return Err((
            true,
            format!("no node answers at {}", home_socket.display()),
        ));
    }
    let query = ListSchemasQuery {
        include_definition_ids: Some(true),
        ..ListSchemasQuery::default()
    };
    let reply = match database {
        Some(db) => client
            .param("database", db)
            .call::<DatabaseListSchemasRoute>(&query),
        None => client.call::<ListSchemasRoute>(&query),
    }
    .map_err(|error| (false, describe(&error)))?;
    held_schemas(reply).map_err(|error| (false, error))
}

fn app_node_definitions(socket: &Path, database: Option<&str>) -> Result<Held, String> {
    let request = DatabasesRequest::Schemas(DatabasesSchemasRequest {
        action: ActionSchemas,
        database: database.map(|db| DatabaseSelector(db.to_owned())),
        include_full: None,
        include_definition_ids: Some(true),
    });
    let reply = crate::app_databases::post_databases(
        socket,
        &request,
        Duration::from_secs(30),
        "POST /v1/x/databases",
    )
    .map_err(|error| format!("cannot read schemas from the node: {error}"))?;
    let DatabasesReply::Schemas(reply) = reply else {
        return Err("cannot read schemas from the node: the reply is not a schema list".into());
    };
    held_schemas(reply).map_err(|error| format!("cannot read schemas from the node: {error}"))
}

/// The definition id and the field marks of each held schema.
fn held_schemas(reply: SchemasListReply) -> Result<Held, String> {
    let (mut out, mut marks) = (BTreeMap::new(), BTreeMap::new());
    for row in reply.schemas {
        if let Some(field_keys) = row.field_keys.flatten() {
            marks.insert(row.name.clone(), field_keys);
        }
        out.insert(row.name, row.definition_id.flatten());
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
    if item.retention.is_some() && namespace != app_id {
        return Err(refused(
            &name,
            &format!("app '{app_id}' may not set retention on namespace '{namespace}'"),
        ));
    }
    let schema = item
        .schema
        .to_declared()
        .map_err(|error| refused(&name, &format!("the definition does not declare: {error}")))?;
    match mode {
        SocketMode::Owner(socket) => {
            let request = AppDeclareSchemaRequest {
                app_id: namespace.to_owned(),
                schema,
                intent: None,
                retention: item.retention,
            };
            let client = Client::at(socket)
                .timeout(lastdb_node::lastdb_uds::admin_handler_timeout())
                .header(X_LASTDB_APP, app_id.to_owned());
            match database {
                Some(db) => client
                    .param("database", db)
                    .call::<DatabaseAppsDeclareSchemaRoute>(&request),
                None => client.call::<AppsDeclareSchemaRoute>(&request),
            }
            .map_err(|error| refused(&name, &describe(&error)))?;
        }
        SocketMode::App(socket) => {
            let request = DatabasesRequest::DeclareSchema(DatabasesDeclareRequest {
                action: ActionDeclareSchema,
                database: database.map(|db| DatabaseSelector(db.to_owned())),
                schema,
                intent: None,
                retention: item.retention,
                app_id: Some(namespace.to_owned()),
            });
            crate::app_databases::post_databases(
                socket,
                &request,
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

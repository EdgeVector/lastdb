//! A closed set of typed owner operations. Sharing tools choose the action
//! here so a call for reading grants cannot sign a change or export a link.

use super::Document;
use crate::uds_client::{describe, Client};
use lastdb_api::route::{
    AppsDeclareSchemaRoute, DatabasesCreateRoute, DatabasesListRoute, DatabasesRoute, OpsRoute,
    StatusRoute,
};
use lastdb_api::{AppDeclareSchemaRequest, CreateDatabaseRequest, DatabasesRequest};
use serde::{Deserialize, Serialize};
use std::path::Path;

fn reply<T: Serialize>(result: Result<T, lastdb_api::Error>) -> Result<Document, String> {
    let data = result.map_err(|e| describe(&e))?;
    serde_json::to_value(data).map_err(|e| e.to_string())
}

pub(super) fn call(home: &Path, name: &str, args: &Document) -> Result<Document, String> {
    let client = Client::owner(home).for_mcp();
    match name {
        "node_status" => reply(client.get::<StatusRoute>()),
        "node_ops" => reply(client.get::<OpsRoute>()),
        "databases_list" => reply(client.get::<DatabasesListRoute>()),
        "database_create" => {
            let request = CreateDatabaseRequest::deserialize(args).map_err(|e| e.to_string())?;
            if !lastdb_node::profile::valid_database_name(&request.name) {
                return Err("Invalid database name".into());
            }
            reply(client.call::<DatabasesCreateRoute>(&request))
        }
        "schema_declare" => {
            let request = AppDeclareSchemaRequest::deserialize(args).map_err(|e| e.to_string())?;
            reply(client.call::<AppsDeclareSchemaRoute>(&request))
        }
        "grants_list" => sharing(&client, "grants", args),
        "grant_member" => sharing(&client, "grant", args),
        "remove_member" => sharing(&client, "remove_member", args),
        _ => Err(format!("Unknown owner tool {name}")),
    }
}

fn sharing(client: &Client, action: &str, args: &Document) -> Result<Document, String> {
    if args["database"]
        .as_str()
        .is_none_or(|s| s.trim().is_empty())
    {
        return Err("A database name or ID is required".into());
    }
    if action != "grants" {
        let key = args["grantee"].as_str().unwrap_or_default();
        if key.len() != 64
            || !key
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return Err("Expected a member node key of 64 lowercase hex characters".into());
        }
    }
    let mut input = args.clone();
    input["action"] = action.into();
    let request = DatabasesRequest::deserialize(&input).map_err(|e| e.to_string())?;
    reply(client.call::<DatabasesRoute>(&request))
}

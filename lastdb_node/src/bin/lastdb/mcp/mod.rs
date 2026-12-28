//! LastDB's local MCP server. Only the MCP envelopes are open JSON. Every
//! database operation goes through the same typed owner client as the CLI.

mod apps;
mod owner;
mod policy;
mod protocol;
mod records;

use crate::uds_client::{describe, resolve_client_home_and_socket, Client};
use lastdb_api::route::VersionRoute;
use lastdb_api::AnyJson as Document;
use serde::Deserialize;
use std::path::{Path, PathBuf};

pub(super) fn run(
    data_dir: Option<PathBuf>,
    read_only: bool,
    allow_apps: bool,
    allow_sharing: bool,
) -> Result<(), String> {
    if read_only && allow_sharing {
        return Err("--read-only cannot be combined with --allow-sharing".into());
    }
    if read_only && allow_apps {
        return Err("--read-only cannot be combined with --allow-apps".into());
    }
    let (home, socket) = resolve_client_home_and_socket(data_dir)?;
    if socket != Client::owner(&home).socket()
        || [
            "LASTDB_APP",
            "LASTDB_APP_ID",
            crate::app_sandbox::ENV_IN_APP_SANDBOX,
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|v| !v.is_empty()))
    {
        return Err("lastdb mcp requires the owner's environment and owner socket".into());
    }

    let mut tools = apps::tools()?;
    if !allow_apps
        && std::env::var("LASTDB_MCP_APPS")
            .unwrap_or_default()
            .is_empty()
    {
        tools.retain(|tool| tool["name"] != "app_run");
    }
    tools.extend(records::tools()?);
    tools.extend(definitions(include_str!("owner.json"))?);
    if allow_sharing {
        tools.extend(definitions(include_str!("sharing.json"))?);
    }
    if read_only {
        tools.retain(|tool| tool["annotations"]["readOnlyHint"] == true);
    }
    protocol::serve(&home, &tools, allow_apps)
}

fn object<const N: usize>(fields: [(&str, Document); N]) -> Document {
    Document::Object(
        fields
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    name: String,
    description: String,
    properties: Document,
    required: Vec<String>,
    read_only: bool,
}

fn definitions(source: &str) -> Result<Vec<Document>, String> {
    let defs: Vec<Definition> = serde_json::from_str(source).map_err(|e| e.to_string())?;
    Ok(defs
        .into_iter()
        .map(|def| {
            let external = matches!(
                def.name.as_str(),
                "app_run" | "grants_list" | "grant_member" | "remove_member"
            );
            object([
                ("name", def.name.into()),
                ("description", def.description.into()),
                (
                    "inputSchema",
                    object([
                        ("type", "object".into()),
                        ("properties", def.properties),
                        ("required", def.required.into()),
                        ("additionalProperties", false.into()),
                    ]),
                ),
                (
                    "annotations",
                    object([
                        ("readOnlyHint", def.read_only.into()),
                        ("destructiveHint", (!def.read_only).into()),
                        ("openWorldHint", external.into()),
                    ]),
                ),
            ])
        })
        .collect())
}

// An MCP session can outlive a node upgrade. Verify even the app routes,
// which the typed CLI client ordinarily treats as version-independent.
fn check_node(home: &Path) -> Result<(), String> {
    let version = Client::owner(home)
        .for_mcp()
        .get::<VersionRoute>()
        .map_err(|err| format!("Cannot reach a compatible LastDB owner. {}", describe(&err)))?;
    if version.api_version != lastdb_api::API_VERSION
        || version.app_api_version != lastdb_api::APP_API_VERSION
    {
        return Err(
            "LastDB API version mismatch. Restart MCP with the CLI for the running node.".into(),
        );
    }
    Ok(())
}

fn call(home: &Path, name: &str, args: &Document, allow_apps: bool) -> Result<Document, String> {
    if !matches!(name, "apps_list" | "app_skill") {
        check_node(home)?;
    }
    match name {
        "apps_list" | "app_skill" | "app_run" => apps::call(home, name, args, allow_apps),
        "schemas_list" | "schema_get" | "records_read" | "records_write" | "records_changes" => {
            records::call(home, name, args)
        }
        _ => owner::call(home, name, args),
    }
}

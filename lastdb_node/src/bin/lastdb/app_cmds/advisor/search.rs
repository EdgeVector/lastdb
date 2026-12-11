//! Public registry catalog search (`lastdb app search`).

use std::collections::BTreeMap;

use app_identity_crypto::ListEntry;
use lastdb_cloud_api::registry::{Dependencies, InterfaceSchemaSet};
use serde::Serialize;

use super::registry::{resolve_environment, RegistryClient};
use crate::cli_defs::AppSearchArgs;

#[derive(Serialize)]
struct SearchAppRow<'a> {
    app_id: &'a str,
    version: &'a str,
    score: u64,
    description: Option<&'a str>,
    publisher_account: &'a str,
    schemas_read: Vec<&'a str>,
    schemas_write: Vec<&'a str>,
    dependencies: Dependencies,
}

/// `lastdb app search --json`.
#[derive(Serialize)]
struct SearchJson<'a> {
    channel: &'a str,
    environment: &'a str,
    query: Option<&'a str>,
    apps: &'a [SearchAppRow<'a>],
}

/// Search or browse listed public apps on the selected registry channel.
pub(crate) fn search(args: &AppSearchArgs) -> Result<(), String> {
    let env = resolve_environment(args.registry.env.as_deref())?;
    let env_name = env.as_str();
    let client = RegistryClient::new(env, &args.registry.channel)?;
    let (list, descriptions) = client.load_list_with_descriptions()?;
    let rank_scores = load_rank_scores(&client);
    let query = args
        .query
        .as_deref()
        .map(str::trim)
        .filter(|q| !q.is_empty());
    let needle = query.map(str::to_ascii_lowercase);
    let mut rows: Vec<SearchAppRow<'_>> = list
        .apps
        .iter()
        .filter_map(|entry| {
            if entry.status != "listed" {
                return None;
            }
            let desc = descriptions.get(&entry.app_id).map(String::as_str);
            if !needle
                .as_deref()
                .is_none_or(|q| matches_query(entry, desc, q))
            {
                return None;
            }
            let score = rank_scores.get(&entry.app_id).copied().unwrap_or(0);
            Some(SearchAppRow {
                app_id: &entry.app_id,
                version: &entry.app_version,
                score,
                description: desc,
                publisher_account: &entry.publisher_account,
                schemas_read: schema_names(entry.access.as_ref().map(|a| &a.read)),
                schemas_write: schema_names(entry.access.as_ref().map(|a| &a.write)),
                dependencies: entry
                    .dependencies
                    .clone()
                    .unwrap_or_else(|| Dependencies::Ranges(BTreeMap::new())),
            })
        })
        .collect();
    rows.sort_by(|left, right| {
        right
            .score
            .cmp(&left.score)
            .then_with(|| left.app_id.cmp(right.app_id))
    });
    if args.json {
        crate::print_pretty_json(&SearchJson {
            channel: &args.registry.channel,
            environment: env_name,
            query,
            apps: &rows,
        });
    } else {
        print_human(&rows, env_name, &args.registry.channel, query);
    }
    Ok(())
}

pub(super) fn extract_descriptions(bytes: &[u8]) -> BTreeMap<String, String> {
    /// The two fields of a list row this reads; the signed list is verified elsewhere.
    #[derive(serde::Deserialize)]
    struct Row {
        app_id: String,
        #[serde(default)]
        description: Option<String>,
    }
    #[derive(serde::Deserialize)]
    struct Doc {
        #[serde(default)]
        apps: Vec<Row>,
    }
    serde_json::from_slice::<Doc>(bytes)
        .map(|doc| {
            doc.apps
                .into_iter()
                .filter_map(|row| Some((row.app_id, row.description?)))
                .collect()
        })
        .unwrap_or_default()
}

fn load_rank_scores(client: &RegistryClient) -> BTreeMap<String, u64> {
    match client.load_rank() {
        Ok(doc) => doc
            .apps
            .into_iter()
            .map(|app| (app.app_id, app.score))
            .collect(),
        Err(error) => {
            eprintln!("note: signed registry rank unavailable ({error})");
            BTreeMap::new()
        }
    }
}

fn contains_ci(haystack: &str, needle: &str) -> bool {
    haystack.to_ascii_lowercase().contains(needle)
}

fn schema_set_matches(set: &InterfaceSchemaSet, needle: &str) -> bool {
    match set {
        InterfaceSchemaSet::All(star) => contains_ci(star, needle),
        InterfaceSchemaSet::Named(map) => map.keys().any(|name| contains_ci(name, needle)),
    }
}

fn matches_query(entry: &ListEntry, description: Option<&str>, needle: &str) -> bool {
    if contains_ci(&entry.app_id, needle)
        || contains_ci(&entry.publisher_account, needle)
        || description.is_some_and(|desc| contains_ci(desc, needle))
    {
        return true;
    }
    let Some(access) = &entry.access else {
        return false;
    };
    schema_set_matches(&access.read, needle)
        || schema_set_matches(&access.write, needle)
        || access.extensions.iter().any(|ext| contains_ci(ext, needle))
}

fn schema_names(set: Option<&InterfaceSchemaSet>) -> Vec<&str> {
    match set {
        None => Vec::new(),
        Some(InterfaceSchemaSet::All(star)) => vec![star.as_str()],
        Some(InterfaceSchemaSet::Named(map)) => map.keys().map(String::as_str).collect(),
    }
}

fn clean_summary(text: Option<&str>) -> String {
    let Some(raw) = text else {
        return "-".to_owned();
    };
    let joined = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if joined.is_empty() {
        "-".to_owned()
    } else {
        joined
    }
}

fn print_human(rows: &[SearchAppRow<'_>], env: &str, channel: &str, query: Option<&str>) {
    if rows.is_empty() {
        if let Some(q) = query {
            println!("No public apps matching '{q}' on {env}/{channel}.");
        } else {
            println!("No public apps listed on {env}/{channel}.");
        }
        return;
    }
    let id_width = rows
        .iter()
        .map(|row| row.app_id.len())
        .max()
        .unwrap_or(3)
        .max("APP".len());
    let ver_width = rows
        .iter()
        .map(|row| row.version.len())
        .max()
        .unwrap_or(7)
        .max("VERSION".len());
    let score_width = rows
        .iter()
        .map(|row| row.score.to_string().len())
        .max()
        .unwrap_or(5)
        .max("SCORE".len());
    println!(
        "{:<id_width$}  {:<ver_width$}  {:>score_width$}  DESCRIPTION",
        "APP", "VERSION", "SCORE"
    );
    for row in rows {
        println!(
            "{:<id_width$}  {:<ver_width$}  {:>score_width$}  {}",
            row.app_id,
            row.version,
            row.score,
            clean_summary(row.description)
        );
    }
}

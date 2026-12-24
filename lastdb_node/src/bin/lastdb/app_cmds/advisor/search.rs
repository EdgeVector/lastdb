//! Public registry catalog search (`lastdb app search`).

use std::collections::BTreeMap;

use app_identity_crypto::ListEntry;
use lastdb_api::cli::app::{AppSearchJson, AppSearchRowJson};
use lastdb_cloud_api::registry::{Dependencies, InterfaceSchemaSet};
use lastdb_cloud_api::registry_store::{StoreAppDto, StoreDocumentDto};

use super::registry::{resolve_environment, RegistryClient};
use super::search_filter::{dependency_map, star_mean, Query};
use super::store_doc;
use crate::cli_defs::AppSearchArgs;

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
    let parsed = Query::parse(query);
    let store = load_store(&client, parsed.needs_store())?;
    let store_rows: BTreeMap<&str, &StoreAppDto> = store
        .iter()
        .flat_map(|document| &document.apps)
        .map(|row| (row.app_id.as_str(), row))
        .collect();
    let dependencies = dependency_map(&list.apps);
    let mut rows: Vec<AppSearchRowJson> = list
        .apps
        .iter()
        .filter_map(|entry| {
            if entry.status != "listed" {
                return None;
            }
            let desc = descriptions.get(&entry.app_id).map(String::as_str);
            let profile = store_rows.get(entry.app_id.as_str()).copied();
            if !parsed.matches_tokens(entry, profile, &dependencies)
                || !parsed.text.as_deref().is_none_or(|q| {
                    matches_query(entry, desc, q) || matches_profile(profile, store.as_ref(), q)
                })
            {
                return None;
            }
            let score = rank_scores.get(&entry.app_id).copied().unwrap_or(0);
            Some(AppSearchRowJson {
                app_id: entry.app_id.clone(),
                version: entry.app_version.clone(),
                score,
                description: desc.map(str::to_owned),
                publisher_account: entry.publisher_account.clone(),
                schemas_read: schema_names(entry.access.as_ref().map(|a| &a.read)),
                schemas_write: schema_names(entry.access.as_ref().map(|a| &a.write)),
                dependencies: entry
                    .dependencies
                    .clone()
                    .map(|Dependencies::Ranges(ranges)| ranges)
                    .unwrap_or_default(),
                display_name: profile.and_then(|row| row.display_name.clone()),
                category: profile.and_then(|row| row.category.clone()),
                tags: profile
                    .filter(|row| !row.tags.is_empty())
                    .map(|row| row.tags.clone()),
                installs_verified: profile.and_then(|row| row.installs_verified),
                installs_verified_7d: profile.and_then(|row| row.installs_verified_7d),
                installs_anonymous: profile.and_then(|row| row.installs_anonymous),
                installs_anonymous_7d: profile.and_then(|row| row.installs_anonymous_7d),
                popularity: profile.and_then(|row| row.popularity),
                stars: profile.and_then(|row| row.stars.clone()),
            })
        })
        .collect();
    // A store number the registry has not published sorts last; ties fall back to the rank.
    // Verified installs come first: anyone can send an anonymous count, so it only breaks ties.
    let store_number: fn(&AppSearchRowJson) -> Option<(u64, u64)> = match args.sort.as_str() {
        "popular" => |row: &AppSearchRowJson| row.popularity.map(|n| (n, 0)),
        "rating" => |row: &AppSearchRowJson| row.stars.as_deref().and_then(star_mean),
        "installs" => |row: &AppSearchRowJson| pair(row.installs_verified, row.installs_anonymous),
        "hot" => {
            |row: &AppSearchRowJson| pair(row.installs_verified_7d, row.installs_anonymous_7d)
        }
        _ => |_: &AppSearchRowJson| None,
    };
    if args.sort == "name" {
        rows.sort_by(|left, right| left.app_id.cmp(&right.app_id));
    } else {
        rows.sort_by(|left, right| {
            store_number(right)
                .cmp(&store_number(left))
                .then_with(|| right.score.cmp(&left.score))
                .then_with(|| left.app_id.cmp(&right.app_id))
        });
    }
    if args.json {
        crate::print_pretty_json(&AppSearchJson {
            channel: args.registry.channel.clone(),
            environment: env_name.to_owned(),
            query: query.map(str::to_owned),
            apps: rows,
        });
    } else {
        print_human(&rows, env_name, &args.registry.channel, query);
    }
    Ok(())
}

fn load_rank_scores(client: &RegistryClient) -> BTreeMap<String, u64> {
    match client.load_rank() {
        Ok(doc) => doc
            .apps
            .iter()
            .map(|app| (app.app_id.clone(), app.score))
            .collect(),
        Err(error) => {
            eprintln!("note: signed registry rank unavailable ({error})");
            BTreeMap::new()
        }
    }
}

/// The signed store document. It adds to the list, so search goes on without it unless the
/// query has a `tag:` or `category:` token, which only it can answer.
fn load_store(client: &RegistryClient, required: bool) -> Result<Option<StoreDocumentDto>, String> {
    match store_doc::load(client) {
        Ok(document) => Ok(Some(document)),
        Err(error) if required => Err(error),
        Err(error) => {
            eprintln!("note: signed registry store unavailable ({error})");
            Ok(None)
        }
    }
}

/// Whether the free text is in the app's display name, tags or category name.
fn matches_profile(
    profile: Option<&StoreAppDto>,
    store: Option<&StoreDocumentDto>,
    needle: &str,
) -> bool {
    let Some(row) = profile else {
        return false;
    };
    let category_name = row.category.as_ref().and_then(|id| {
        store?
            .categories
            .iter()
            .find(|category| category.id == *id)
            .map(|category| category.name.as_str())
    });
    row.display_name
        .as_deref()
        .is_some_and(|name| contains_ci(name, needle))
        || row.tags.iter().any(|tag| tag.contains(needle))
        || row
            .category
            .as_deref()
            .is_some_and(|id| id.contains(needle))
        || category_name.is_some_and(|name| contains_ci(name, needle))
}

/// The verified and the anonymous count of a row; nothing when the registry published neither.
fn pair(verified: Option<u64>, anonymous: Option<u64>) -> Option<(u64, u64)> {
    (verified.is_some() || anonymous.is_some())
        .then(|| (verified.unwrap_or(0), anonymous.unwrap_or(0)))
}

/// The INSTALLS cell: the verified installs, and the anonymous ones after a `+`.
fn installs_cell(row: &AppSearchRowJson) -> String {
    match pair(row.installs_verified, row.installs_anonymous) {
        None => String::new(),
        Some((verified, 0)) => verified.to_string(),
        Some((verified, anonymous)) => format!("{verified} (+{anonymous} anonymous)"),
    }
}

/// The RATING cell: the mean to one decimal place, and the number of ratings.
fn rating_cell(row: &AppSearchRowJson) -> String {
    match row.stars.as_deref().and_then(star_mean) {
        None => String::new(),
        Some((mean, count)) => {
            let tenths = (mean + 5) / 10;
            format!("{}.{} ({count})", tenths / 10, tenths % 10)
        }
    }
}

/// The width of an optional column: 0 when no row has a value for it.
fn column_width(rows: &[AppSearchRowJson], cell: fn(&AppSearchRowJson) -> String, title: &str) -> usize {
    match rows.iter().map(|row| cell(row).len()).max().unwrap_or(0) {
        0 => 0,
        width => width.max(title.len()),
    }
}

/// A cell of an optional column, or nothing when the column is not shown.
fn padded(text: &str, width: usize) -> String {
    if width == 0 {
        String::new()
    } else {
        format!("{text:<width$}  ")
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

fn schema_names(set: Option<&InterfaceSchemaSet>) -> Vec<String> {
    match set {
        None => Vec::new(),
        Some(InterfaceSchemaSet::All(star)) => vec![star.clone()],
        Some(InterfaceSchemaSet::Named(map)) => map.keys().cloned().collect(),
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

fn print_human(rows: &[AppSearchRowJson], env: &str, channel: &str, query: Option<&str>) {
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
    let rating_width = column_width(rows, rating_cell, "RATING");
    let installs_width = column_width(rows, installs_cell, "INSTALLS");
    println!(
        "{:<id_width$}  {:<ver_width$}  {:>score_width$}  {}{}DESCRIPTION",
        "APP",
        "VERSION",
        "SCORE",
        padded("RATING", rating_width),
        padded("INSTALLS", installs_width)
    );
    for row in rows {
        println!(
            "{:<id_width$}  {:<ver_width$}  {:>score_width$}  {}{}{}",
            row.app_id,
            row.version,
            row.score,
            padded(&rating_cell(row), rating_width),
            padded(&installs_cell(row), installs_width),
            clean_summary(row.description.as_deref())
        );
    }
}

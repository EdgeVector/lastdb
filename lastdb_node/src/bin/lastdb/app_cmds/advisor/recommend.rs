//! Apps that go with the installed apps (`lastdb app recommend`).
//!
//! The registry signs which apps go together and why. This command joins that document with
//! the install receipts on this machine. It sends the registry nothing about them.

use std::collections::{BTreeMap, BTreeSet};

use lastdb_api::cli::app::{AppRecommendJson, AppRecommendReasonJson, AppRecommendRowJson};
use lastdb_cloud_api::registry::RecommendDocumentDto;

use super::recommend_doc;
use super::registry::{resolve_environment, RegistryClient};
use crate::app_registry_index::dependency_state;
use crate::cli_defs::AppRecommendArgs;

/// Recommend listed public apps that the registry relates to the installed apps.
pub(crate) fn recommend(args: &AppRecommendArgs) -> Result<(), String> {
    let env = resolve_environment(args.registry.env.as_deref())?;
    let env_name = env.as_str();
    let channel = args.registry.channel.as_str();
    let client = RegistryClient::new(env, channel)?;
    let (list, descriptions) = client.load_list_with_descriptions()?;
    let document = recommend_doc::load(&client)?;
    let installed: BTreeSet<String> = dependency_state::installed_quiet()?.into_keys().collect();
    let listed: BTreeMap<&str, &str> = list
        .apps
        .iter()
        .filter(|entry| entry.status == "listed")
        .map(|entry| (entry.app_id.as_str(), entry.app_version.as_str()))
        .collect();
    let apps = rows(&document, &installed, &listed, &descriptions);
    if args.json {
        crate::print_pretty_json(&AppRecommendJson {
            channel: channel.to_owned(),
            environment: env_name.to_owned(),
            installed: installed.into_iter().collect(),
            apps,
        });
    } else {
        print_human(&apps, installed.len(), env_name, channel);
    }
    Ok(())
}

/// Join the signed rows of the installed apps: one output row for each related app that is
/// listed and not installed, with the scores of its reasons added.
fn rows(
    document: &RecommendDocumentDto,
    installed: &BTreeSet<String>,
    listed: &BTreeMap<&str, &str>,
    descriptions: &BTreeMap<String, String>,
) -> Vec<AppRecommendRowJson> {
    let mut found: BTreeMap<&str, Vec<AppRecommendReasonJson>> = BTreeMap::new();
    for row in &document.apps {
        if !installed.contains(&row.app_id) {
            continue;
        }
        for related in &row.related {
            if installed.contains(&related.app_id) || !listed.contains_key(related.app_id.as_str())
            {
                continue;
            }
            found
                .entry(related.app_id.as_str())
                .or_default()
                .push(AppRecommendReasonJson {
                    installed_app: row.app_id.clone(),
                    score: related.score,
                    reason: related.reason.clone(),
                });
        }
    }
    let mut rows: Vec<AppRecommendRowJson> = found
        .into_iter()
        .filter_map(|(app_id, mut reasons)| {
            reasons.sort_by(|left, right| {
                right
                    .score
                    .cmp(&left.score)
                    .then_with(|| left.installed_app.cmp(&right.installed_app))
            });
            Some(AppRecommendRowJson {
                app_id: app_id.to_owned(),
                version: (*listed.get(app_id)?).to_owned(),
                score: reasons
                    .iter()
                    .fold(0u64, |sum, reason| sum.saturating_add(reason.score)),
                description: descriptions.get(app_id).cloned(),
                reasons,
            })
        })
        .collect();
    rows.sort_by(|left, right| {
        right
            .score
            .cmp(&left.score)
            .then_with(|| left.app_id.cmp(&right.app_id))
    });
    rows
}

fn why(row: &AppRecommendRowJson) -> String {
    let Some(first) = row.reasons.first() else {
        return "-".to_owned();
    };
    match row.reasons.len() - 1 {
        0 => first.reason.clone(),
        more => format!("{} (+{more} more)", first.reason),
    }
}

fn print_human(rows: &[AppRecommendRowJson], installed: usize, env: &str, channel: &str) {
    if installed == 0 {
        println!("No apps are installed on this machine. Browse with `lastdb app search`.");
        return;
    }
    if rows.is_empty() {
        println!("No recommendations on {env}/{channel} for the {installed} installed app(s).");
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
    println!("{:<id_width$}  {:<ver_width$}  WHY", "APP", "VERSION");
    for row in rows {
        println!(
            "{:<id_width$}  {:<ver_width$}  {}",
            row.app_id,
            row.version,
            why(row)
        );
    }
    println!("Install one with `lastdb app install <APP>`.");
}

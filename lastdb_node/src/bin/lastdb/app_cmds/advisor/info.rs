//! Public registry app inspection (`lastdb app info`).

use super::registry::{resolve_environment, RegistryClient};
use crate::cli_defs::AppInfoArgs;
use app_identity_crypto::{
    tarball_key, InterfaceList, ListEntry, RegistryTarballMeta, SignedAppKeyRotation,
    SignedAppRevocation,
};
use lastdb_cloud_api::registry::{
    Dependencies, InterfaceAccess, InterfaceSchemaSet, PublisherDelegation,
};
use schema_service_core::ranking::RankedApp;
use std::collections::BTreeMap;

struct AppSupplyChain<'a> {
    current_tarball: Option<&'a RegistryTarballMeta>,
    tarballs: &'a BTreeMap<String, RegistryTarballMeta>,
    key_rotations: Vec<&'a SignedAppKeyRotation>,
    revocations: Vec<&'a SignedAppRevocation>,
}

impl<'a> AppSupplyChain<'a> {
    fn from_list(entry: &ListEntry, list: &'a InterfaceList) -> Self {
        let key = tarball_key(&entry.app_id, &entry.sha);
        Self {
            current_tarball: list.tarballs.get(&key),
            tarballs: &list.tarballs,
            key_rotations: list
                .key_rotations
                .iter()
                .filter(|r| r.app_id == entry.app_id)
                .collect(),
            revocations: list
                .revocations
                .iter()
                .filter(|r| r.statement.app_id == entry.app_id)
                .collect(),
        }
    }
}

/// Inspect one public app listing from `releases.signed.json` plus optional rank score.
pub(crate) fn info(args: &AppInfoArgs) -> Result<(), String> {
    if !app_identity_crypto::valid_app_id(&args.app_id) {
        return Err("invalid app_id".into());
    }
    let env = resolve_environment(args.registry.env.as_deref())?;
    let env_name = env.as_str();
    let client = RegistryClient::new(env, &args.registry.channel)?;
    let list = client.load_list()?;
    let entry = list
        .apps
        .iter()
        .find(|row| row.app_id == args.app_id)
        .ok_or_else(|| {
            format!(
                "{} on {env_name}",
                crate::app_cmds::app_not_found_error(&args.app_id, &args.registry.channel)
            )
        })?;
    let rank = match client.load_rank() {
        Ok(doc) => doc.apps.iter().find(|app| app.app_id == args.app_id).cloned(),
        Err(error) => {
            eprintln!("note: signed registry rank unavailable ({error})");
            None
        }
    };
    let releases: Vec<&ListEntry> = list
        .releases
        .iter()
        .filter(|row| row.app_id == args.app_id)
        .collect();
    let supply_chain = AppSupplyChain::from_list(entry, &list);
    if args.json {
        crate::print_pretty_json(&info_json(
            entry,
            env_name,
            rank.as_ref(),
            &releases,
            &supply_chain,
        ));
    } else {
        print_human_info(entry, env_name, rank.as_ref(), &releases, &supply_chain);
    }
    Ok(())
}

/// `lastdb app info --json`: one public listing with its supply chain and rank.
#[derive(serde::Serialize)]
struct AppInfoListing<'a> {
    app_id: &'a str,
    environment: &'a str,
    channel: &'a str,
    api_version: u32,
    app_version: &'a str,
    status: &'a str,
    published_at: &'a str,
    lastdb_build: &'a str,
    publisher_account: &'a str,
    publisher_key: &'a str,
    publisher_delegation: Option<&'a PublisherDelegation>,
    source: &'a str,
    sha: &'a str,
    tarball: Option<&'a RegistryTarballMeta>,
    access: Option<&'a InterfaceAccess>,
    dependencies: Option<&'a Dependencies>,
    indexers: Option<&'a [String]>,
    indexer: Option<bool>,
    rank: Option<&'a RankedApp>,
    key_rotations: &'a [&'a SignedAppKeyRotation],
    revocations: &'a [&'a SignedAppRevocation],
    releases: Vec<AppInfoRelease<'a>>,
}

/// One release row of [`AppInfoListing`].
#[derive(serde::Serialize)]
struct AppInfoRelease<'a> {
    app_version: &'a str,
    sha: &'a str,
    published_at: &'a str,
    lastdb_build: &'a str,
    has_tarball: bool,
}

fn info_json<'a>(
    entry: &'a ListEntry,
    env: &'a str,
    rank: Option<&'a RankedApp>,
    releases: &[&'a ListEntry],
    supply_chain: &'a AppSupplyChain<'a>,
) -> AppInfoListing<'a> {
    let releases = releases
        .iter()
        .map(|row| AppInfoRelease {
            app_version: &row.app_version,
            sha: &row.sha,
            published_at: &row.published_at,
            lastdb_build: &row.lastdb_build,
            has_tarball: supply_chain
                .tarballs
                .contains_key(&tarball_key(&row.app_id, &row.sha)),
        })
        .collect();
    AppInfoListing {
        app_id: &entry.app_id,
        environment: env,
        channel: &entry.channel,
        api_version: entry.api_version,
        app_version: &entry.app_version,
        status: &entry.status,
        published_at: &entry.published_at,
        lastdb_build: &entry.lastdb_build,
        publisher_account: &entry.publisher_account,
        publisher_key: &entry.publisher_key,
        publisher_delegation: entry.publisher_delegation.as_ref(),
        source: &entry.source,
        sha: &entry.sha,
        tarball: supply_chain.current_tarball,
        access: entry.access.as_ref(),
        dependencies: entry.dependencies.as_ref(),
        indexers: entry.indexers.as_deref(),
        indexer: entry.indexer,
        rank,
        key_rotations: &supply_chain.key_rotations,
        revocations: &supply_chain.revocations,
        releases,
    }
}

fn print_human_info(
    entry: &ListEntry,
    env: &str,
    rank: Option<&RankedApp>,
    releases: &[&ListEntry],
    supply_chain: &AppSupplyChain<'_>,
) {
    println!("App:           {}", entry.app_id);
    println!("Environment:   {env}");
    println!(
        "Channel:       {} (app API {})",
        entry.channel, entry.api_version
    );
    println!("Version:       {}", entry.app_version);
    println!("Status:        {}", entry.status);
    println!("Published at:  {}", entry.published_at);
    println!("LastDB build:  {}", entry.lastdb_build);
    println!("Publisher:     {}", entry.publisher_account);
    println!("Publisher key: {}", entry.publisher_key);
    if let Some(delegation) = &entry.publisher_delegation {
        println!("Delegate key:  {}", delegation.delegate_key);
    }
    println!("Source:        {}", entry.source);
    println!("Commit SHA:    {}", entry.sha);
    if let Some(tb) = supply_chain.current_tarball {
        println!("Tarball:       {} ({} bytes)", tb.sha256, tb.size);
    } else {
        println!("Tarball:       none");
    }
    if let Some(ranked) = rank {
        println!(
            "Rank score:    {} (reader_writer={} adoption={} indexer={})",
            ranked.score, ranked.links.reader_writer, ranked.links.adoption, ranked.links.indexer
        );
    } else {
        println!("Rank score:    unranked");
    }
    print_access(entry);
    print_dependencies(entry);
    if let Some(indexers) = entry.indexers.as_deref().filter(|ids| !ids.is_empty()) {
        println!("Indexers:      {}", indexers.join(", "));
    }
    if entry.indexer == Some(true) {
        println!("Indexer:       true");
    }
    if !supply_chain.key_rotations.is_empty() {
        println!("Key rotations: {}", supply_chain.key_rotations.len());
    }
    if !supply_chain.revocations.is_empty() {
        println!("Revocations:   {}", supply_chain.revocations.len());
    }
    if !releases.is_empty() {
        println!("Releases:");
        for row in releases {
            println!("  {}\t{}\t{}", row.app_version, row.sha, row.published_at);
        }
    }
}

fn print_access(entry: &ListEntry) {
    let Some(access) = &entry.access else {
        println!("Access:        none");
        return;
    };
    println!("Access:");
    print_schema_set("read", &access.read);
    print_schema_set("write", &access.write);
    let extensions = if access.extensions.is_empty() {
        "none".to_owned()
    } else {
        access.extensions.join(", ")
    };
    println!("  extensions:  {extensions}");
}

fn print_schema_set(side: &str, set: &InterfaceSchemaSet) {
    match set {
        InterfaceSchemaSet::All(star) => println!("  {side:<11}  {star}"),
        InterfaceSchemaSet::Named(map) if map.is_empty() => println!("  {side:<11}  none"),
        InterfaceSchemaSet::Named(map) => {
            println!("  {side}:");
            for (name, hash) in map {
                println!("    {name} ({hash})");
            }
        }
    }
}

fn print_dependencies(entry: &ListEntry) {
    match &entry.dependencies {
        None => println!("Dependencies:  none"),
        Some(Dependencies::Ranges(map)) if map.is_empty() => println!("Dependencies:  none"),
        Some(Dependencies::Ranges(map)) => {
            println!("Dependencies:");
            for (app, range) in map {
                println!("  {app}: {range}");
            }
        }
    }
}

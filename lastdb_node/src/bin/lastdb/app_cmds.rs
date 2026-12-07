use super::*;
use crate::app_registry_index::{self as registry, managed as host};
use lastdb_node::profile::endpoints::Environment;
use std::path::{Path, PathBuf};

#[path = "app_cmds/advisor/mod.rs"]
mod advisor;
#[path = "app_cmds/catalog_candidates.rs"]
mod catalog_candidates;
#[path = "app_cmds/checkout_install.rs"]
mod checkout_install;
#[path = "app_cmds/dependency_consent.rs"]
mod dependency_consent;
#[path = "app_cmds/dependency_install.rs"]
mod dependency_install;
#[path = "app_cmds/dependency_resolve.rs"]
mod dependency_resolve;
#[path = "app_cmds/dev_install.rs"]
mod dev_install;
#[path = "app_cmds/install_command.rs"]
mod install_command;
#[path = "app_cmds/install_policy.rs"]
mod install_policy;
#[path = "app_cmds/interface_publish.rs"]
mod interface_publish;
#[path = "app_cmds/lifecycle.rs"]
mod lifecycle;
#[path = "app_cmds/owner_app.rs"]
mod owner_app;
#[path = "app_cmds/publish_credentials.rs"]
mod publish_credentials;
#[path = "app_cmds/publish_key.rs"]
mod publish_key;
#[path = "app_cmds/publish_links.rs"]
mod publish_links;
#[path = "app_cmds/publish_preview.rs"]
mod publish_preview;
#[path = "app_cmds/publish_tarball.rs"]
mod publish_tarball;
#[path = "app_cmds/revocation_enforce.rs"]
mod revocation_enforce;
#[path = "app_cmds/revoke.rs"]
mod revoke;
#[path = "app_cmds/rotate_key.rs"]
mod rotate_key;
#[path = "app_cmds/withdraw.rs"]
mod withdraw;

/// Substring identifying a catalog entry that requires a newer LastDB build.
pub(super) const INCOMPATIBLE_APP_NEEDLE: &str = "uses a newer registry format";

pub(super) fn incompatible_app_error(app: &str) -> String {
    format!(
        "app '{app}' {INCOMPATIBLE_APP_NEEDLE} that requires a newer LastDB version (run 'lastdb upgrade')"
    )
}

/// The apps the running node can install, with where and how they were read.
struct Catalog {
    list: registry::InterfaceList,
    incompatible: Vec<registry::IncompatibleEntry>,
    location: registry::IndexLocation,
    trust: String,
    /// Build and where it was read from.
    node: (String, &'static str),
    /// The node's minimum supported and current app API versions.
    range: (u32, u32),
}

impl Catalog {
    fn has_incompatible_app(&self, app_id: &str) -> bool {
        self.incompatible
            .iter()
            .any(|inc| inc.in_apps && inc.app_id == app_id)
    }
}

fn parse_catalog_env(raw: Option<&str>) -> Result<Option<Environment>, String> {
    raw.map(|v| Environment::try_from_str(v).map_err(|_| "--env must be dev or prod".to_owned()))
        .transpose()
}

pub(crate) fn pin_app_env(home: &Path, env_flag: Option<&str>) -> Result<(), String> {
    if let Some(env) = parse_catalog_env(env_flag)? {
        lastdb_node::profile::endpoints::set_home_environment(env);
    }
    lastdb_node::cloud::pin_environment_from_home(home);
    Ok(())
}

fn load_catalog(
    home: &Path,
    ch: Option<&str>,
    index: Option<&str>,
    env_override: Option<Environment>,
    trust_key: Option<&str>,
    fresh: bool,
) -> Result<Catalog, String> {
    let ch = ch.unwrap_or(registry::DEFAULT_CHANNEL);
    let loc = registry::IndexLocation::resolve(index, env_override)?;
    let (vk, trust) = registry::resolve_list_trust_key(trust_key, &loc, env_override)?;
    let (build, node_src, api, outbox, min_api) = registry::running_node(home)?;
    let range = (min_api, api);
    let loaded = if fresh {
        crate::block_on(
            "app catalog",
            registry::fetch_supported_fresh(&loc, ch, range, &vk),
        )?
    } else {
        crate::block_on(
            "app catalog",
            registry::fetch_supported(&loc, ch, range, &vk),
        )?
    };
    let mut list = loaded.list;
    let (revs, rots) = (list.revocations.clone(), list.key_rotations.clone());
    list.apps.retain(|e| {
        e.outbox_format_version.is_none_or(|v| v == outbox)
            && !registry::is_entry_revoked_with_rotations(e, &revs, &rots)
    });
    list.releases
        .retain(|e| !registry::is_entry_revoked_with_rotations(e, &revs, &rots));
    Ok(Catalog {
        list,
        incompatible: loaded.incompatible,
        location: loc,
        trust,
        node: (build, node_src),
        range,
    })
}

fn saved_private_locators(
    home: &Path,
    env_override: Option<Environment>,
) -> Result<Vec<String>, String> {
    let env = env_override.unwrap_or_else(Environment::from_env_or_prod);
    let preferred = lastdb_node::cloud::load_verified_cloud_credentials(home)
        .ok()
        .flatten()
        .and_then(|c| c.expected_account_id);
    registry::private_lists::saved_locators_for_env(env, preferred.as_deref())
}

fn missing_app_error(app: &str, (min_api, api): (u32, u32), explicit_index: bool) -> String {
    if explicit_index {
        return format!("no app '{app}' was proved with lastdb app API {min_api} to {api}");
    }
    format!(
        "no app '{app}' was proved with lastdb app API {min_api} to {api}; if '{app}' is a private app you own, run 'lastdb app show {app} --save' first or pass --index"
    )
}

pub(super) fn app_command(data_dir: Option<PathBuf>, action: AppCommand) -> Result<(), String> {
    let home = lastdb_node::host::resolve_home(data_dir)?;
    match action {
        AppCommand::Run { .. } | AppCommand::Prepare { .. } => {
            unreachable!("app launch commands are dispatched before registry commands")
        }
        AppCommand::Rollback { app_id, .. } => {
            print_pretty_json(&host::rollback(&app_id, &home)?);
            Ok(())
        }
        AppCommand::Status { app_id, check, .. } => {
            lastdb_node::cloud::pin_environment_from_home(&home);
            lifecycle::status_apps(&home, app_id.as_deref(), check)
        }
        AppCommand::Publish(args) if args.dry_run => publish_preview::run(&home, &args),
        AppCommand::Publish(args) => interface_publish::publish_interface(&home, &args),
        AppCommand::PublishKey { action } => publish_key::run(&home, action),
        AppCommand::DevInstall(args) => dev_install::install(&home, &args),
        AppCommand::Show(args) => owner_app::show_owned_app(&home, &args),
        AppCommand::Info(args) => {
            pin_app_env(&home, args.registry.env.as_deref())?;
            advisor::info(&args)
        }
        AppCommand::Search(args) => {
            pin_app_env(&home, args.registry.env.as_deref())?;
            advisor::search(&args)
        }
        AppCommand::Withdraw(args) => withdraw::run(&home, &args),
        AppCommand::Revoke(args) => revoke::run(&home, &args),
        AppCommand::RotateKey(args) => rotate_key::run(&home, &args),
        AppCommand::List {
            app_id,
            catalog_entry,
            source,
            json,
        } => {
            pin_app_env(&home, source.env.as_deref())?;
            list_apps(&home, app_id.as_deref(), catalog_entry, json, &source)
        }
        AppCommand::Install { .. } | AppCommand::Upgrade { .. } => {
            install_command::run(&home, action)
        }
        AppCommand::Remove {
            app_id,
            delete_data,
            post_install_stopped,
            ..
        } => {
            print_pretty_json(&registry::remove::remove(
                &app_id,
                &home,
                delete_data,
                post_install_stopped,
            )?);
            Ok(())
        }
        AppCommand::Review(args) => {
            pin_app_env(&home, args.registry.env.as_deref())?;
            advisor::review(&args)
        }
        AppCommand::Plan(args) => {
            pin_app_env(&home, args.registry.env.as_deref())?;
            advisor::plan(&args)
        }
        AppCommand::Recommend(args) => {
            pin_app_env(&home, args.registry.env.as_deref())?;
            advisor::recommend(&args)
        }
        AppCommand::Rank(args) => {
            pin_app_env(&home, args.registry.env.as_deref())?;
            advisor::rank(&args)
        }
        AppCommand::Earnings(args) => match args.action {
            Some(AppEarningsAction::Credit { amount_cents, json }) => {
                crate::cloud_cmds::developer_bill_credit(&home, amount_cents, json || args.json)
            }
            None => crate::cloud_cmds::developer_earnings(&home, args.json),
        },
        AppCommand::New(args) => advisor::new_app(args),
    }
}

fn find_catalog_for_app(
    home: &Path,
    app_id: &str,
    src: &CatalogSource,
    env_override: Option<Environment>,
) -> Result<Catalog, String> {
    let explicit = registry::IndexLocation::has_explicit_source(src.index.as_deref());
    let primary = load_catalog(
        home,
        src.channel.as_deref(),
        src.index.as_deref(),
        env_override,
        src.trust_key.as_deref(),
        false,
    );
    if explicit {
        return primary;
    }
    let mut range_hint = None;
    let mut incompatible_found = false;
    match primary {
        Ok(cat) => {
            if cat.list.apps.iter().any(|e| e.app_id == app_id) {
                return Ok(cat);
            }
            incompatible_found |= cat.has_incompatible_app(app_id);
            range_hint = Some(cat.range);
        }
        Err(e) if e.starts_with(registry::NO_LIST_PREFIX) => {}
        Err(e) => return Err(e),
    }
    for loc in saved_private_locators(home, env_override)? {
        match load_catalog(
            home,
            src.channel.as_deref(),
            Some(&loc),
            env_override,
            src.trust_key.as_deref(),
            false,
        ) {
            Ok(cat) if cat.list.apps.iter().any(|e| e.app_id == app_id) => return Ok(cat),
            Ok(cat) => {
                incompatible_found |= cat.has_incompatible_app(app_id);
                range_hint = Some(cat.range);
            }
            Err(e) if e.starts_with(registry::NO_LIST_PREFIX) => {}
            Err(e) => return Err(e),
        }
    }
    if incompatible_found {
        return Err(incompatible_app_error(app_id));
    }
    let range = if let Some(r) = range_hint {
        r
    } else {
        let (_, _, api, _, min_api) = registry::running_node(home)?;
        (min_api, api)
    };
    Err(missing_app_error(app_id, range, false))
}

fn list_apps(
    home: &Path,
    app_id: Option<&str>,
    catalog_entry: bool,
    json: bool,
    src: &CatalogSource,
) -> Result<(), String> {
    let env_override = parse_catalog_env(src.env.as_deref())?;
    let Some(app_id) = app_id else {
        let Catalog {
            list,
            incompatible,
            range: (min_api, api),
            ..
        } = load_catalog(
            home,
            src.channel.as_deref(),
            src.index.as_deref(),
            env_override,
            src.trust_key.as_deref(),
            false,
        )?;
        if json {
            print_pretty_json(&list);
        } else {
            println!(
                "# {} app API {min_api} to {api} · newest list app API {} sequence {} · generated {}",
                list.channel, list.api_version, list.seq, list.generated_at
            );
            for e in &list.apps {
                println!("{}\t{}\t{}", e.app_id, e.app_version, e.sha);
            }
            let skipped: Vec<&str> = incompatible
                .iter()
                .filter_map(|inc| inc.in_apps.then_some(inc.app_id.as_str()))
                .collect();
            if !skipped.is_empty() {
                eprintln!(
                    "note: skipped {} app(s) requiring a newer LastDB version (run 'lastdb upgrade'): {}",
                    skipped.len(),
                    skipped.join(", ")
                );
            }
        }
        return Ok(());
    };
    let explicit = registry::IndexLocation::has_explicit_source(src.index.as_deref());
    let cat = find_catalog_for_app(home, app_id, src, env_override)?;
    let e = cat
        .list
        .apps
        .iter()
        .find(|e| e.app_id == app_id)
        .ok_or_else(|| {
            if cat.has_incompatible_app(app_id) {
                incompatible_app_error(app_id)
            } else {
                missing_app_error(app_id, cat.range, explicit)
            }
        })?;
    let (nb, ns) = &cat.node;
    let index = cat.location.describe_interface(&e.channel, e.api_version);
    if catalog_entry || json {
        print_pretty_json(e);
    } else {
        println!(
            "{} {} @ {} proved with lastdb {nb} ({ns}) at {}\n  source: {}\n  index: {index} (trust: {})",
            e.app_id, e.app_version, e.sha, e.published_at, e.source, cat.trust
        );
    }
    Ok(())
}

/// Setup uses the same resolver and never accepts a dependency plan implicitly.
pub(crate) fn install_selected(
    home: &Path,
    (accept_install, accept_publisher, dependency_plan): (bool, Option<&str>, Option<&str>),
    inactive: bool,
    app_ids: &[String],
    src: &CatalogSource,
    excluded: &[String],
) -> Result<Vec<host::ManagedReceipt>, String> {
    dependency_install::install(
        home,
        dependency_install::Consent {
            install: accept_install,
            publisher: accept_publisher,
            dependency_plan,
            json: true,
            report: false,
            excluded,
        },
        inactive,
        app_ids,
        src,
    )
}

pub(crate) fn pending_dependency_error(error: &str) -> Option<serde_json::Value> {
    dependency_install::pending_error(error)
}

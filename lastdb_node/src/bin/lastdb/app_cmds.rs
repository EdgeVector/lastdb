use super::*;
use crate::app_registry_index::managed::ReceiptExt;
use crate::app_registry_index::{self as registry, managed as host};
use lastdb_node::profile::endpoints::Environment;
use std::path::{Path, PathBuf};

#[path = "app_cmds/advisor/mod.rs"]
mod advisor;
#[path = "app_cmds/catalog_candidates.rs"]
mod catalog_candidates;
#[path = "app_cmds/checkout_install.rs"]
mod checkout_install;
#[path = "app_cmds/dependency_install.rs"]
mod dependency_install;
#[path = "app_cmds/dependency_resolve.rs"]
mod dependency_resolve;
#[path = "app_cmds/dev_install.rs"]
mod dev_install;
#[path = "app_cmds/install_command.rs"]
mod install_command;
#[path = "app_cmds/install_count.rs"]
mod install_count;
#[path = "app_cmds/install_consent.rs"]
mod install_consent;
#[path = "app_cmds/install_policy.rs"]
mod install_policy;
#[path = "app_cmds/interface_publish.rs"]
mod interface_publish;
#[path = "app_cmds/lifecycle.rs"]
mod lifecycle;
#[path = "app_cmds/list_command.rs"]
mod list_command;
#[path = "app_cmds/owner_app.rs"]
mod owner_app;
#[path = "app_cmds/publish_check.rs"]
mod publish_check;
#[path = "app_cmds/publish_credentials.rs"]
mod publish_credentials;
#[path = "app_cmds/publish_key.rs"]
mod publish_key;
#[path = "app_cmds/publish_links.rs"]
mod publish_links;
#[path = "app_cmds/publish_plan.rs"]
mod publish_plan;
#[path = "app_cmds/publish_profile.rs"]
mod publish_profile;
#[path = "app_cmds/publish_preview.rs"]
mod publish_preview;
#[path = "app_cmds/publish_tarball.rs"]
mod publish_tarball;
#[path = "app_cmds/registry_not_found.rs"]
mod registry_not_found;
#[path = "app_cmds/revocation_enforce.rs"]
mod revocation_enforce;
#[path = "app_cmds/revoke.rs"]
mod revoke;
#[path = "app_cmds/rotate_key.rs"]
mod rotate_key;
#[path = "app_cmds/skills.rs"]
pub(super) mod skills;
#[path = "app_cmds/rate.rs"]
mod rate;
#[path = "app_cmds/withdraw.rs"]
mod withdraw;

/// Substring identifying an app the list may carry in a form that needs a newer LastDB build.
pub(super) const INCOMPATIBLE_APP_NEEDLE: &str = "uses a newer registry format";

pub(super) fn incompatible_app_error(app: &str) -> String {
    format!(
        "app '{app}' {INCOMPATIBLE_APP_NEEDLE} that requires a newer LastDB version (run 'lastdb upgrade')"
    )
}

/// The apps the running node can install, with where and how they were read.
struct Catalog {
    list: registry::InterfaceList,
    /// List members this build skipped because it cannot read or verify them.
    skipped: usize,
    location: registry::IndexLocation,
    trust: String,
    /// Build and where it was read from.
    node: (String, &'static str),
    /// The node's minimum supported and current app API versions.
    range: (u32, u32),
}

impl Catalog {
    /// The list skipped members this build cannot read, and `app_id` is not among those it
    /// read: the app may be listed in a form that needs a newer LastDB.
    fn has_incompatible_app(&self, app_id: &str) -> bool {
        self.skipped > 0 && !self.list.apps.iter().any(|entry| entry.app_id == app_id)
    }
}

fn parse_catalog_env(raw: Option<&str>) -> Result<Option<Environment>, String> {
    raw.map(|v| Environment::try_from_str(v).map_err(|_| "--env must be dev or prod".to_owned()))
        .transpose()
}

pub(crate) fn pin_app_env(home: &Path, env_flag: Option<&str>) -> Result<(), String> {
    let env = parse_catalog_env(env_flag)?;
    if let Some(env) = env {
        lastdb_node::profile::endpoints::set_home_environment(env);
    }
    if env.is_none() && !crate::app_sandbox::caller_is_sandboxed() {
        lastdb_node::cloud::pin_environment_from_home(home);
    }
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
    let node = registry::running_node(home)?;
    load_catalog_for(&node, ch, index, env_override, trust_key, fresh)
}

fn load_catalog_for(
    node: &registry::RunningNode,
    ch: Option<&str>,
    index: Option<&str>,
    env_override: Option<Environment>,
    trust_key: Option<&str>,
    fresh: bool,
) -> Result<Catalog, String> {
    let ch = ch.unwrap_or(registry::DEFAULT_CHANNEL);
    let loc = registry::IndexLocation::resolve(index, env_override)?;
    let (vk, trust) = registry::resolve_list_trust_key(trust_key, &loc, env_override)?;
    let api = node.app_api_version;
    // A node reads registry lists for its own app API version only.
    let range = (api, api);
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
    let revoked_tarballs: std::collections::HashSet<String> = list
        .tarballs
        .iter()
        .filter(|(k, meta)| {
            k.split_once('@').is_some_and(|(app_id, _)| {
                registry::is_tarball_revoked_with_rotations(app_id, meta, &revs, &rots)
            })
        })
        .map(|(k, _)| k.clone())
        .collect();
    list.tarballs.retain(|k, _| !revoked_tarballs.contains(k));
    list.apps.retain(|e| {
        !registry::is_entry_revoked_with_rotations(e, &revs, &rots)
            && !revoked_tarballs.contains(&app_identity_crypto::tarball_key(&e.app_id, &e.sha))
    });
    list.releases.retain(|e| {
        !registry::is_entry_revoked_with_rotations(e, &revs, &rots)
            && !revoked_tarballs.contains(&app_identity_crypto::tarball_key(&e.app_id, &e.sha))
    });
    Ok(Catalog {
        list,
        skipped: loaded.skipped,
        location: loc,
        trust,
        node: (node.build.clone(), node.source),
        range,
    })
}

fn saved_private_locators(
    home: &Path,
    env_override: Option<Environment>,
) -> Result<Vec<String>, String> {
    if crate::app_sandbox::caller_is_sandboxed() {
        return Ok(Vec::new());
    }
    let env = env_override.unwrap_or_else(Environment::from_env_or_prod);
    let preferred = lastdb_node::cloud::load_verified_cloud_credentials(home)
        .ok()
        .flatten()
        .and_then(|c| c.expected_account_id);
    registry::private_lists::saved_locators_for_env(env, preferred.as_deref())
}

/// An error that names an app the registry does not list starts with this. The command
/// then exits with `APP_NOT_FOUND_EXIT`, so a script can tell a wrong app name from a
/// network or registry failure (exit 1).
pub(super) const APP_NOT_FOUND_PREFIX: &str = "No app named '";

/// Exit status for a missing app. Exit 2 stays with command-line usage errors.
pub(super) const APP_NOT_FOUND_EXIT: i32 = 3;

pub(super) fn app_not_found_error(app: &str, channel: &str) -> String {
    format!("{APP_NOT_FOUND_PREFIX}{app}' in the registry (channel {channel})")
}

/// The exit status for a failed `lastdb` command.
/// The exit status of `lastdb status` when no node answers.
pub(super) const NOT_RUNNING_EXIT: i32 = 7;
/// The exit status of a command whose code or list expired (`lastdb pair qr`).
pub(super) const EXPIRED_EXIT: i32 = 8;
/// The message of a pairing code that expired before a phone took it.
const PAIRING_EXPIRED: &str = "pairing code expired";

/// The exit status of a failed command. 2 is only a command line the parser refuses.
pub(super) fn exit_status_for(error: &str) -> i32 {
    if error.starts_with(APP_NOT_FOUND_PREFIX) {
        APP_NOT_FOUND_EXIT
    } else if error == PAIRING_EXPIRED {
        EXPIRED_EXIT
    } else {
        1
    }
}

/// A failure under `--json`: the one `ErrorEnvelope` of the sockets, on stdout (the message also
/// goes to stderr). A message that
/// ends with a contract code in parentheses (`uds_client::describe`) keeps that code; a missing
/// app is `not_found`; any other failure is `invalid_request`.
pub(super) fn print_json_failure(error: &str) {
    if crate::uds_client::JSON_PRINTED.load(std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    let code = error
        .strip_suffix(')')
        .and_then(|head| head.rsplit_once(" ("))
        .and_then(|(_, code)| lastdb_api::ErrorCode::from_wire(code))
        .unwrap_or(if error.starts_with(APP_NOT_FOUND_PREFIX) {
            lastdb_api::ErrorCode::NotFound
        } else {
            lastdb_api::ErrorCode::InvalidRequest
        });
    let mut failure = lastdb_api::Error::new(code, error);
    failure.retryable = false;
    failure.retry_after_ms = None;
    print_pretty_json(&lastdb_api::ErrorEnvelope::from(failure));
}

fn missing_app_error(
    app: &str,
    channel: &str,
    (min_api, api): (u32, u32),
    explicit_index: bool,
) -> String {
    let base = format!(
        "{}; this LastDB supports app API {min_api} to {api}. Check the name with 'lastdb app list'",
        app_not_found_error(app, channel)
    );
    if explicit_index {
        return base;
    }
    format!("{base}. If '{app}' is a private app you own, run 'lastdb app show {app} --save' first or pass --index")
}

pub(super) fn app_command(data_dir: Option<PathBuf>, action: AppCommand) -> Result<(), String> {
    let home = lastdb_node::host::resolve_home(data_dir)?;
    match action {
        AppCommand::Run { .. } | AppCommand::Prepare { .. } => {
            unreachable!("app launch commands are dispatched before registry commands")
        }
        AppCommand::Supervise => crate::app_registry_index::background::supervise(&home),
        AppCommand::Rollback { app_id, .. } => {
            print_pretty_json(&host::rollback(&app_id, &home)?.redacted());
            Ok(())
        }
        AppCommand::Status {
            app_id,
            check,
            json,
            table,
            offline,
        } => {
            pin_app_env(&home, None)?;
            // A parser reads a pipe, so a pipe keeps the JSON it always got.
            let table = table || (!json && std::io::IsTerminal::is_terminal(&std::io::stdout()));
            lifecycle::status_apps(&home, app_id.as_deref(), check, table.then_some(!offline))
        }
        AppCommand::Publish(args)
            if args.profile_only && (args.check || args.dry_run || args.prepare.is_some()) =>
        {
            Err("--profile-only cannot be used with --prepare, --dry-run or --check".into())
        }
        AppCommand::Publish(args) if args.check => publish_check::run(&home, &args),
        AppCommand::Publish(args) if args.dry_run => publish_preview::run(&home, &args),
        AppCommand::Publish(args) => interface_publish::publish_interface(&home, &args),
        AppCommand::PublishKey { action } => publish_key::run(&home, action),
        AppCommand::DevInstall(args) => dev_install::install(&home, &args),
        AppCommand::Show(args) => owner_app::show_owned_app(&home, &args),
        AppCommand::Search(args) => {
            pin_app_env(&home, args.registry.env.as_deref())?;
            advisor::search(&args)
        }
        AppCommand::Recommend(args) => {
            pin_app_env(&home, args.registry.env.as_deref())?;
            advisor::recommend(&args)
        }
        AppCommand::Skills { .. } => unreachable!("skills dispatch before node app commands"),
        AppCommand::Rate(args) => rate::run(&home, &args),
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
            list_command::list_apps(&home, app_id.as_deref(), catalog_entry, json, &source)
        }
        AppCommand::Install { .. } | AppCommand::Upgrade { .. } => {
            let _mutating = registry::enter_mutating_catalog();
            let result = install_command::run(&home, action);
            if result.is_ok() {
                crate::agent_skill_setup::register(&home);
            }
            result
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
        AppCommand::Earnings(args) => match args.action {
            Some(AppEarningsAction::Credit { amount_cents, json }) => {
                crate::cloud_cmds::developer_bill_credit(&home, amount_cents, json || args.json)
            }
            Some(AppEarningsAction::PayoutSetup { json }) => {
                crate::cloud_cmds::developer_payout_setup(&home, json || args.json)
            }
            Some(AppEarningsAction::Payout { amount_cents, json }) => {
                crate::cloud_cmds::developer_payout(&home, amount_cents, json || args.json)
            }
            None => crate::cloud_cmds::developer_earnings(&home, args.json),
        },
        AppCommand::New(args) => advisor::new_app(args),
    }
}

/// Setup uses the same resolver. It accepts the named app's install steps;
/// its dependencies install automatically, as they do for every install.
pub(crate) fn install_selected(
    home: &Path,
    app_ids: &[String],
    src: &CatalogSource,
    excluded: &[String],
) -> Result<Vec<host::InstallReceipt>, String> {
    let _mutating = registry::enter_mutating_catalog();
    dependency_install::install(
        home,
        dependency_install::Consent {
            install: true,
            publisher: None,
            json: true,
            report: false,
            excluded,
        },
        false,
        app_ids,
        src,
    )
}

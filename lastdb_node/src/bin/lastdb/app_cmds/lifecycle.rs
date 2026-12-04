//! Installed app status inspection and fleet/per-app upgrade operations.

use super::{dependency_install, parse_catalog_env, print_pretty_json, CatalogSource};
use crate::app_registry_index::{self as registry, managed as host};
use lastdb_node::profile::endpoints::Environment;
use serde_json::json;
use std::path::Path;

fn installed_app_ids() -> Result<Vec<String>, String> {
    let root = host::apps_root()?;
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    for entry in std::fs::read_dir(root).map_err(|e| e.to_string())? {
        let e = entry.map_err(|e| e.to_string())?;
        if e.path()
            .join("current")
            .join(registry::RECEIPT_FILE)
            .is_file()
        {
            names.push(e.file_name().to_string_lossy().into_owned());
        }
    }
    names.sort();
    Ok(names)
}

fn upgrade_one(
    home: &Path,
    consent: dependency_install::Consent<'_>,
    polling: bool,
    src: &CatalogSource,
    app: &str,
) -> Result<Option<serde_json::Value>, String> {
    let root = host::app_root(app)?;
    let cur = host::receipt(&root.join("current"))?;
    let env_override = parse_catalog_env(src.env.as_deref())?;
    let target_env = env_override.unwrap_or_else(Environment::from_env_or_prod);
    let migrated = if src.index.is_none() && cur.index.trim().starts_with("lastsecrets://") {
        Some(registry::private_lists::saved_locator_for_account(
            target_env, &cur.listing.publisher_account,
        )?.ok_or_else(|| format!("saved private registry index is no longer supported; run 'lastdb app show {app} --save'"))?)
    } else {
        None
    };
    let ch = src.channel.as_deref().unwrap_or(&cur.channel);
    let stamp = root.join(disk_format::layout::MANAGED_LAST_CHECKED_FILE);
    if polling
        && consent.excluded.is_empty()
        && ch == "stable"
        && std::fs::metadata(&stamp)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|d| d.as_secs() < 3600)
    {
        let _set_lock = registry::dependency_state::lock()?;
        registry::dependency_transaction::recover(home)?;
        let _lock = host::lock(&root)?;
        host::verify_or_restore(&root, home, &host::receipt(&root.join("current"))?)?;
        return Ok(None);
    }
    let effective = CatalogSource {
        env: src.env.clone(),
        channel: Some(ch.to_owned()),
        index: src
            .index
            .clone()
            .or(migrated)
            .or_else(|| env_override.is_none().then(|| cur.index.clone())),
        trust_key: src.trust_key.clone(),
    };
    let receipts = dependency_install::install(
        home,
        dependency_install::Consent {
            report: false,
            ..consent
        },
        cur.inactive,
        &[app.to_owned()],
        &effective,
    )?;
    std::fs::write(&stamp, chrono::Utc::now().to_rfc3339()).map_err(|e| e.to_string())?;
    let changed = receipts.iter().any(|r| r.app_id == app && r.sha != cur.sha);
    let receipt = receipts.iter().find(|r| r.app_id == app);
    Ok((!polling || changed)
        .then(|| json!({"app":app,"state":"current","receipt":receipt,"receipts":receipts})))
}

/// `--accept-publisher` names one key, so it goes with exactly one app.
pub(super) fn one_app_for_publisher(accept: Option<&str>, apps: usize) -> Result<(), String> {
    if accept.is_some() && apps != 1 {
        return Err("--accept-publisher takes exactly one app".into());
    }
    Ok(())
}

pub(super) fn upgrade_apps(
    home: &Path,
    all: bool,
    consent: dependency_install::Consent<'_>,
    ids: &[String],
    src: &CatalogSource,
) -> Result<(), String> {
    let names = if all {
        installed_app_ids()?
    } else {
        ids.to_vec()
    };
    let polling = std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1");
    if polling && (consent.publisher.is_some() || consent.dependency_plan.is_some()) {
        return Err("the registry poll never accepts a changed publisher key".into());
    }
    one_app_for_publisher(consent.publisher, names.len())?;
    let (mut results, mut failed) = (Vec::new(), false);
    for app in &names {
        match upgrade_one(home, consent, polling, src, app) {
            Ok(Some(res)) => results.push(res),
            Ok(None) => {}
            Err(error) => {
                failed = true;
                if let Some(mut pending) = dependency_install::pending_error(&error) {
                    pending["app"] = json!(app);
                    results.push(pending);
                    continue;
                }
                let blocked = error.contains("--accept-dependency-plan")
                    || error.contains("--accept-install");
                results.push(json!({"app": app, "state": if blocked { "blocked" } else { "red" }, "error": error}));
            }
        }
    }
    if !polling || !results.is_empty() {
        print_pretty_json(&results);
    }
    (!failed)
        .then_some(())
        .ok_or_else(|| "one or more app upgrades failed; prior versions retained".into())
}

pub(super) fn status_apps(home: &Path, app_id: Option<&str>, check: bool) -> Result<(), String> {
    let names = app_id.map_or_else(installed_app_ids, |app| Ok(vec![app.to_owned()]))?;
    let (mut rows, mut failed) = (Vec::new(), false);
    for app in names {
        let root = host::app_root(&app)?;
        match host::receipt(&root.join("current")) {
            Ok(r) => {
                // With --check: the app's probe, then one read through every field its
                // key its manifest declares. A probe can pass while the node refuses those.
                let probe = host::verify(&root, check.then_some(home), &r)
                    .and_then(|()| {
                        if check && !r.inactive {
                            registry::key_reads::check(&root, home, &r)
                        } else {
                            Ok(())
                        }
                    })
                    .err();
                failed |= probe.is_some();
                let state = match (probe.is_some(), r.inactive) {
                    (true, _) => "red",
                    (false, true) => "inactive",
                    (false, false) => "current",
                };
                let act = std::fs::read_link(root.join("current")).ok();
                let pri = std::fs::read_link(root.join("previous")).ok();
                rows.push(json!({"app": app, "state": state, "installed_release": r.sha, "active_release": act, "prior_release": pri, "probe": probe, "receipt": r}));
            }
            Err(error) => {
                failed = true;
                rows.push(json!({"app": app, "state": "not_installed", "error": error}));
            }
        }
    }
    print_pretty_json(&rows);
    (!failed)
        .then_some(())
        .ok_or_else(|| "one or more apps are unhealthy".into())
}

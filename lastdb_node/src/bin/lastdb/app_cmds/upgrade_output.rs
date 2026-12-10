//! JSON and human-readable output formatting for `lastdb app upgrade`.

use serde_json::{json, Value};

use super::status_table::{print_status_table, StatusLine, StatusListings};
use crate::app_registry_index::{self as registry, managed as host};

pub(crate) enum UpgradeOutcome {
    Current {
        app: String,
        changed: bool,
        receipt: Option<host::ManagedReceipt>,
        revocation: Option<registry::SignedAppRevocation>,
    },
    RolledBack {
        app: String,
        receipt: host::ManagedReceipt,
        revocation: Option<registry::SignedAppRevocation>,
        unsatisfied_dependency: Option<String>,
    },
    Deactivated {
        app: String,
        receipt: host::ManagedReceipt,
        revocation: Option<registry::SignedAppRevocation>,
        unsatisfied_dependency: Option<String>,
    },
    Pending(Value),
    ErrorState {
        app: String,
        state: &'static str,
        error: String,
    },
}

fn redact_receipt(receipt: &host::ManagedReceipt) -> host::ManagedReceipt {
    let mut out = receipt.clone();
    out.index = registry::private_lists::redact_locator(&out.index);
    out
}

fn short_sha(sha: &str) -> String {
    sha.chars().take(8).collect()
}

fn format_pending_human(doc: &Value) -> String {
    let app = doc.get("app").and_then(Value::as_str).unwrap_or("app");
    let state = doc
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("pending");
    let hash = doc.get("accept_dependency_plan").and_then(Value::as_str);
    match state {
        "needs_dependency_approval" => match hash {
            Some(plan) => {
                format!("{app}: dependency approval required (repeat with --accept-dependency-plan {plan})")
            }
            None => format!("{app}: dependency approval required"),
        },
        "needs_install_consent" => {
            format!("{app}: install consent required (repeat with --accept-install)")
        }
        "dependency_plan_changed" => match hash {
            Some(plan) => {
                format!(
                    "{app}: dependency plan changed (repeat with --accept-dependency-plan {plan})"
                )
            }
            None => {
                format!("{app}: dependency plan changed (repeat without --accept-dependency-plan)")
            }
        },
        _ => format!("{app}: {state}"),
    }
}

impl UpgradeOutcome {
    pub(super) fn to_json(&self) -> Value {
        match self {
            Self::Current {
                app,
                receipt,
                revocation,
                ..
            } => {
                let receipt = receipt.as_ref().map(redact_receipt);
                let mut row = json!({"app": app, "state": "current", "receipt": receipt});
                if let Some(rev) = revocation {
                    row["revocation"] = json!(rev);
                }
                row
            }
            Self::RolledBack {
                app,
                receipt,
                revocation,
                unsatisfied_dependency,
            } => state_receipt_json(
                "rolled_back",
                app,
                receipt,
                revocation.as_ref(),
                unsatisfied_dependency.as_deref(),
            ),
            Self::Deactivated {
                app,
                receipt,
                revocation,
                unsatisfied_dependency,
            } => state_receipt_json(
                "deactivated",
                app,
                receipt,
                revocation.as_ref(),
                unsatisfied_dependency.as_deref(),
            ),
            Self::Pending(doc) => doc.clone(),
            Self::ErrorState { app, state, error } => {
                json!({"app": app, "state": state, "error": error})
            }
        }
    }

    pub(super) fn human_line(&self) -> String {
        match self {
            Self::Current {
                app,
                changed,
                receipt,
                ..
            } => match receipt {
                Some(r) => {
                    let sha = short_sha(&r.sha);
                    let suffix = if r.inactive { " (inactive)" } else { "" };
                    if *changed {
                        format!("upgraded {app} to {} ({sha}){suffix}", r.version)
                    } else {
                        format!("{app} {} ({sha}) is already current{suffix}", r.version)
                    }
                }
                None if *changed => format!("upgraded {app}"),
                None => format!("{app} is already current"),
            },
            Self::RolledBack { app, receipt, .. } => {
                let sha = short_sha(&receipt.sha);
                format!("rolled back {app} to {} ({sha})", receipt.version)
            }
            Self::Deactivated { app, receipt, .. } => {
                let sha = short_sha(&receipt.sha);
                format!("deactivated {app} ({} {sha})", receipt.version)
            }
            Self::Pending(doc) => format_pending_human(doc),
            Self::ErrorState { app, state, error } => format!("{app}: {state}: {error}"),
        }
    }
}

fn state_receipt_json(
    state: &str,
    app: &str,
    receipt: &host::ManagedReceipt,
    revocation: Option<&registry::SignedAppRevocation>,
    unsatisfied_dependency: Option<&str>,
) -> Value {
    let mut row = json!({
        "app": app,
        "state": state,
        "receipt": redact_receipt(receipt),
    });
    if let Some(rev) = revocation {
        row["revocation"] = json!(rev);
    }
    if let Some(dep) = unsatisfied_dependency {
        row["unsatisfied_dependency"] = json!(dep);
    }
    row
}

pub(super) fn push_group_error(
    results: &mut Vec<UpgradeOutcome>,
    apps: &[&str],
    polling: bool,
    unlisted: bool,
    error: &str,
) -> bool {
    if polling && apps.len() == 1 && unlisted {
        results.push(UpgradeOutcome::ErrorState {
            app: apps[0].to_owned(),
            state: "unlisted",
            error: registry::private_lists::redact_locator(error),
        });
        return false;
    }
    if let Some(mut pending) = super::super::dependency_install::pending_error(error) {
        pending["app"] = json!(apps[0]);
        if apps.len() > 1 {
            pending["apps"] = json!(apps);
        }
        results.push(UpgradeOutcome::Pending(pending));
        return true;
    }
    let blocked = error.contains("--accept-dependency-plan")
        || error.contains("--accept-install")
        || error.contains(super::super::INCOMPATIBLE_APP_NEEDLE);
    let state = if blocked { "blocked" } else { "red" };
    let redacted = registry::private_lists::redact_locator(error);
    for app in apps {
        results.push(UpgradeOutcome::ErrorState {
            app: (*app).to_owned(),
            state,
            error: redacted.clone(),
        });
    }
    true
}

pub(super) fn emit(outcomes: &[UpgradeOutcome], json_mode: bool, polling: bool) {
    if polling && outcomes.is_empty() {
        return;
    }
    if json_mode {
        let rows: Vec<Value> = outcomes.iter().map(UpgradeOutcome::to_json).collect();
        super::super::print_pretty_json(&rows);
        return;
    }
    if outcomes.is_empty() {
        println!("no managed apps installed");
        return;
    }
    for outcome in outcomes {
        println!("{}", outcome.human_line());
    }
}

/// `table`: `None` prints the JSON array; `Some(lookup)` prints the table, and
/// `lookup` also asks the signed registry whether the publisher key changed.
pub(crate) fn status_apps(
    home: &std::path::Path,
    app_id: Option<&str>,
    check: bool,
    table: Option<bool>,
) -> Result<(), String> {
    let names = app_id.map_or_else(super::installed_app_ids, |app| Ok(vec![app.to_owned()]))?;
    let (mut rows, mut failed) = (Vec::new(), false);
    let mut lines = Vec::new();
    let mut listings = StatusListings::default();
    for app in names {
        let root = host::app_root(&app)?;
        match host::receipt(&root.join("current")) {
            Ok(r) => {
                // With --check: the app's probe, then one read through every field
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
                if let Some(lookup) = table {
                    let key = lookup.then(|| listings.current_key(&r));
                    lines.push(StatusLine::installed(&app, &r, state, probe.as_deref(), key));
                }
                let act = std::fs::read_link(root.join("current")).ok();
                let pri = std::fs::read_link(root.join("previous")).ok();
                let redacted = redact_receipt(&r);
                rows.push(json!({
                    "app": app,
                    "state": state,
                    "installed_release": redacted.sha,
                    "active_release": act,
                    "prior_release": pri,
                    "probe": probe,
                    "receipt": redacted,
                }));
            }
            Err(error) => {
                failed = true;
                let redacted_err = registry::private_lists::redact_locator(&error);
                lines.push(StatusLine::missing(&app, &redacted_err));
                rows.push(json!({"app": app, "state": "not_installed", "error": redacted_err}));
            }
        }
    }
    if table.is_some() {
        print_status_table(&lines);
    } else {
        super::super::print_pretty_json(&rows);
    }
    (!failed)
        .then_some(())
        .ok_or_else(|| "one or more apps are unhealthy".into())
}

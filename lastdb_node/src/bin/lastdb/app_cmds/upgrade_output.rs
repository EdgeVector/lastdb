//! JSON and human-readable output formatting for `lastdb app upgrade`.


use lastdb_api::cli::app_outputs::{StatusRowInstalled, StatusRowNotInstalled};

use super::status_table::{print_status_table, StatusLine, StatusListings};
use crate::app_registry_index::{self as registry, managed as host, managed::ReceiptExt};

type UpgradeRow = lastdb_api::cli::app_outputs::UpgradeRow<
    host::InstallReceipt,
    registry::SignedAppRevocation,
>;
type StatusRow = lastdb_api::cli::app_outputs::StatusRow<host::InstallReceipt>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HeldBack {
    pub version: String,
    pub channel: String,
    pub blockers: Vec<String>,
    /// The newer release was rolled back here; the background updater reports it too.
    pub after_rollback: bool,
}

pub(crate) enum UpgradeOutcome {
    Current {
        app: String,
        changed: bool,
        receipt: Option<host::InstallReceipt>,
        revocation: Option<registry::SignedAppRevocation>,
        held_back: Option<HeldBack>,
    },
    RolledBack {
        app: String,
        receipt: host::InstallReceipt,
        revocation: Option<registry::SignedAppRevocation>,
        unsatisfied_dependency: Option<String>,
    },
    Deactivated {
        app: String,
        receipt: host::InstallReceipt,
        revocation: Option<registry::SignedAppRevocation>,
        unsatisfied_dependency: Option<String>,
    },
    ErrorState {
        app: String,
        state: &'static str,
        error: String,
    },
}

fn short_sha(sha: &str) -> String {
    sha.chars().take(8).collect()
}

impl UpgradeOutcome {
    fn row(&self) -> UpgradeRow {
        use lastdb_api::cli::app_outputs::{UpgradeRowError, UpgradeRowReceipt};
        let receipt_row = |app: &str,
                           receipt: Option<host::InstallReceipt>,
                           revocation: &Option<registry::SignedAppRevocation>,
                           state: &str,
                           unsatisfied: Option<&String>| {
            UpgradeRow::Receipt(UpgradeRowReceipt {
                app: app.to_owned(),
                receipt,
                revocation: revocation.clone(),
                state: state.to_owned(),
                unsatisfied_dependency: unsatisfied.cloned(),
            })
        };
        match self {
            Self::Current {
                app,
                receipt,
                revocation,
                ..
            } => receipt_row(
                app,
                receipt.as_ref().map(ReceiptExt::redacted),
                revocation,
                "current",
                None,
            ),
            Self::RolledBack {
                app,
                receipt,
                revocation,
                unsatisfied_dependency,
            } => receipt_row(
                app,
                Some(receipt.redacted()),
                revocation,
                "rolled_back",
                unsatisfied_dependency.as_ref(),
            ),
            Self::Deactivated {
                app,
                receipt,
                revocation,
                unsatisfied_dependency,
            } => receipt_row(
                app,
                Some(receipt.redacted()),
                revocation,
                "deactivated",
                unsatisfied_dependency.as_ref(),
            ),
            Self::ErrorState { app, state, error } => UpgradeRow::Error(UpgradeRowError {
                app: app.clone(),
                error: error.clone(),
                state: (*state).to_owned(),
            }),
        }
    }

    pub(super) fn human_line(&self) -> String {
        match self {
            Self::Current {
                app,
                changed,
                receipt,
                held_back,
                ..
            } => {
                let hold_reason = held_back.as_ref().map(|h| {
                    let why = if h.blockers.is_empty() {
                        "dependency constraints".to_owned()
                    } else {
                        h.blockers.join("; ")
                    };
                    (h, why)
                });
                match receipt {
                    Some(r) => {
                        let sha = short_sha(&r.sha);
                        let suffix = if r.inactive { " (inactive)" } else { "" };
                        match (*changed, hold_reason) {
                            (true, Some((h, why))) => format!(
                                "upgraded {app} to {} ({sha}){suffix}; {} on {} is held back ({why})",
                                r.app_version, h.version, h.channel
                            ),
                            (true, None) => {
                                format!("upgraded {app} to {} ({sha}){suffix}", r.app_version)
                            }
                            (false, Some((h, why))) => format!(
                                "{app} {} ({sha}){suffix} is held back; {} is listed on {} ({why})",
                                r.app_version, h.version, h.channel
                            ),
                            (false, None) => {
                                format!("{app} {} ({sha}) is already current{suffix}", r.app_version)
                            }
                        }
                    }
                    None if *changed => format!("upgraded {app}"),
                    None => format!("{app} is already current"),
                }
            }
            Self::RolledBack { app, receipt, .. } => {
                let sha = short_sha(&receipt.sha);
                format!("rolled back {app} to {} ({sha})", receipt.app_version)
            }
            Self::Deactivated { app, receipt, .. } => {
                let sha = short_sha(&receipt.sha);
                format!("deactivated {app} ({} {sha})", receipt.app_version)
            }
            Self::ErrorState { app, state, error } => format!("{app}: {state}: {error}"),
        }
    }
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
    let blocked =
        error.contains("--accept-install") || error.contains(super::super::INCOMPATIBLE_APP_NEEDLE);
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
        let rows: Vec<UpgradeRow> = outcomes.iter().map(UpgradeOutcome::row).collect();
        super::super::print_items(&rows);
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
                    lines.push(StatusLine::installed(
                        &app,
                        &r,
                        state,
                        probe.as_deref(),
                        key,
                    ));
                }
                let act = std::fs::read_link(root.join("current")).ok();
                let pri = std::fs::read_link(root.join("previous")).ok();
                let redacted = r.redacted();
                rows.push(StatusRow::Installed(StatusRowInstalled {
                    active_release: act,
                    app,
                    installed_release: redacted.sha.clone(),
                    prior_release: pri,
                    probe,
                    receipt: redacted,
                    state: state.to_owned(),
                }));
            }
            Err(error) => {
                failed = true;
                let redacted_err = registry::private_lists::redact_locator(&error);
                lines.push(StatusLine::missing(&app, &redacted_err));
                rows.push(StatusRow::NotInstalled(StatusRowNotInstalled {
                    app,
                    error: redacted_err,
                    state: "not_installed".to_owned(),
                }));
            }
        }
    }
    if table.is_some() {
        print_status_table(&lines);
    } else {
        super::super::print_items(&rows);
    }
    (!failed)
        .then_some(())
        .ok_or_else(|| "one or more apps are unhealthy".into())
}

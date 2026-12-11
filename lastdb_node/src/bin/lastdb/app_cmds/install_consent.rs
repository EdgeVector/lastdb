//! Install-step consent for the first install of an app a person names.
//! Dependencies, and every upgrade or change of an installed app, apply
//! automatically: no plan, hash, or prompt waits on a person for them
//! (Tom, 2026-12-11).

use std::collections::BTreeSet;
use std::io::{self, IsTerminal};

use serde_json::{json, Value};

#[path = "install_prompt.rs"]
mod prompt;

use super::dependency_install::Consent;
use super::print_pretty_json;
use crate::app_registry_index::dependency_transaction as transaction;

/// True when this app's install steps may run only after `--accept-install`
/// or the interactive yes: the first install of an app the person named.
pub(super) fn needs_acceptance(
    prepared: &transaction::Prepared,
    dependencies: &BTreeSet<String>,
) -> bool {
    prepared.prior.is_none() && !dependencies.contains(&prepared.row.entry.app_id)
}

/// Returns whether the person accepted the install steps of the named apps.
pub(super) fn approve(
    document: &Value,
    prepared: &[transaction::Prepared],
    dependencies: &BTreeSet<String>,
    consent: &Consent<'_>,
) -> Result<bool, String> {
    // A release that was rolled back after a failed check is not retried on
    // its own, not even by the background updater.
    if let Some(held) = prepared.iter().find(|p| p.held_source) {
        if !consent.install {
            let app = &held.row.entry.app_id;
            return Err(format!(
                "release {} of '{app}' is held after a rollback; wait for a newer release, or retry it with `lastdb app install {app} --accept-install`",
                held.row.entry.app_version
            ));
        }
    }
    if consent.install || !prepared.iter().any(|p| needs_acceptance(p, dependencies)) {
        return Ok(consent.install);
    }
    let polling = std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1");
    if !consent.json && !polling && io::stdin().is_terminal() && io::stderr().is_terminal() {
        return prompt::confirm(document, prepared, dependencies);
    }
    if consent.report && !polling {
        print_pretty_json(&json!({
            "state": "needs_install_consent",
            "plan": document,
            "accept_install_required": true,
        }));
    }
    Err("review install instructions and repeat with --accept-install".into())
}

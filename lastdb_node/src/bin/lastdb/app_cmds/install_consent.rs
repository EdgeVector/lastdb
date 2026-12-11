//! Install-step consent for the apps a person named. Dependencies install and
//! change automatically: no plan, hash, or prompt waits on a person for them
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
/// or the interactive yes. A dependency never waits, except for a release that
/// is held after a rollback (a failed release is not retried on its own).
pub(super) fn needs_acceptance(
    prepared: &transaction::Prepared,
    dependencies: &BTreeSet<String>,
) -> bool {
    prepared.held_source
        || (prepared.install_changed && !dependencies.contains(&prepared.row.entry.app_id))
}

/// Returns whether the person accepted the install steps of the named apps.
pub(super) fn approve(
    document: &Value,
    prepared: &[transaction::Prepared],
    dependencies: &BTreeSet<String>,
    consent: &Consent<'_>,
) -> Result<bool, String> {
    if consent.install || !prepared.iter().any(|p| needs_acceptance(p, dependencies)) {
        return Ok(consent.install);
    }
    let polling = std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1");
    if !consent.json && !polling && io::stdin().is_terminal() && io::stderr().is_terminal() {
        return prompt::confirm(document, prepared, dependencies);
    }
    let pending = json!({
        "state": "needs_install_consent",
        "plan": document,
        "accept_install_required": true,
    });
    let message = "review install instructions and repeat with --accept-install".to_owned();
    Err(if consent.report && !polling {
        print_pretty_json(&pending);
        message
    } else {
        format!("{PENDING_PREFIX}{pending}")
    })
}

const PENDING_PREFIX: &str = "install_consent:";

pub(super) fn pending_error(error: &str) -> Option<Value> {
    serde_json::from_str(error.strip_prefix(PENDING_PREFIX)?).ok()
}

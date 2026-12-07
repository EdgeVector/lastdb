//! Interactive consent and approval plan error formatting for dependency installs.

use std::collections::BTreeSet;
use std::io::{self, IsTerminal};

use app_identity_crypto::DependencyRequirements as _;
use serde_json::{json, Value};

#[path = "dependency_prompt.rs"]
mod prompt;

use super::dependency_install::Consent;
use super::print_pretty_json;
use crate::app_registry_index::dependency_transaction as transaction;

fn adds_new_dependency(prepared: &transaction::Prepared) -> Result<bool, String> {
    let Some(prior) = &prepared.prior else {
        return Ok(false);
    };
    let prior_deps = prior
        .listing
        .dependency_requirements()
        .map_err(|e| e.to_string())?;
    let next_deps = prepared
        .row
        .entry
        .dependency_requirements()
        .map_err(|e| e.to_string())?;
    Ok(next_deps
        .keys()
        .any(|dep_id| !prior_deps.contains_key(dep_id)))
}

pub(super) fn approve(
    document: &Value,
    hash: &str,
    prepared: &[transaction::Prepared],
    roots: &BTreeSet<String>,
    consent: &Consent<'_>,
) -> Result<bool, String> {
    let needs_install = prepared.iter().any(|p| p.consent_needed) && !consent.install;
    let mut has_added_dependencies = false;
    for item in prepared {
        if adds_new_dependency(item)? {
            has_added_dependencies = true;
            break;
        }
    }
    let has_dependency_changes = prepared
        .iter()
        .any(|p| !roots.contains(&p.row.entry.app_id))
        || has_added_dependencies;
    let needs_dependency_plan = has_dependency_changes && consent.dependency_plan != Some(hash);
    if consent
        .dependency_plan
        .is_some_and(|accepted| accepted != hash)
    {
        return Err(plan_changed_error(
            consent.report,
            document,
            hash,
            has_dependency_changes,
        ));
    }
    if !needs_install && !needs_dependency_plan {
        return Ok(consent.install);
    }
    let polling = std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1");
    if !consent.json && !polling && io::stdin().is_terminal() && io::stderr().is_terminal() {
        return prompt::confirm(
            document,
            prepared,
            roots,
            needs_install,
            needs_dependency_plan,
        );
    }
    let state = if needs_dependency_plan {
        "needs_dependency_approval"
    } else {
        "needs_install_consent"
    };
    let pending = json!({
        "state": state,
        "plan": document,
        "accept_dependency_plan": needs_dependency_plan.then_some(hash),
        "accept_install_required": needs_install,
    });
    let message = if needs_dependency_plan {
        format!(
            "review the plan and repeat with --accept-dependency-plan {hash}; --accept-install alone never approves installing or changing a dependency"
        )
    } else {
        "review install instructions and repeat with --accept-install".into()
    };
    Err(report_pending(
        consent.report && !polling,
        &pending,
        message,
    ))
}

fn plan_changed_error(
    report: bool,
    document: &Value,
    hash: &str,
    has_dependency_changes: bool,
) -> String {
    let message = if has_dependency_changes {
        format!(
            "the accepted dependency plan does not match; nothing was changed; review the updated plan and repeat with --accept-dependency-plan {hash}"
        )
    } else {
        "the accepted dependency plan does not match; nothing was changed; all required dependencies are already installed, so repeat without --accept-dependency-plan"
            .into()
    };
    report_pending(
        report,
        &json!({
            "state": "dependency_plan_changed",
            "plan": document,
            "accept_dependency_plan": has_dependency_changes.then_some(hash),
        }),
        message,
    )
}

fn report_pending(report: bool, document: &Value, message: String) -> String {
    if report {
        print_pretty_json(document);
        message
    } else {
        format!("dependency_approval:{document}")
    }
}

pub(super) fn pending_error(error: &str) -> Option<Value> {
    serde_json::from_str(error.strip_prefix("dependency_approval:")?).ok()
}

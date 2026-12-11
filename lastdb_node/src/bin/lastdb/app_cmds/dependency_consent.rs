//! Interactive consent and approval plan error formatting for dependency installs.

use std::collections::BTreeSet;
use std::io::{self, IsTerminal};

use app_identity_crypto::DependencyRequirements as _;
use serde::{Deserialize, Serialize};

#[path = "dependency_prompt.rs"]
mod prompt;

use super::dependency_install::Consent;
use super::print_pretty_json;
use crate::app_registry_index::dependency_transaction::{self as transaction, DependencyPlan};
use crate::app_registry_index::managed::ReceiptExt;

/// What an install or upgrade waits for before it changes anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PendingState {
    NeedsDependencyApproval,
    NeedsInstallConsent,
    DependencyPlanChanged,
}

impl PendingState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NeedsDependencyApproval => "needs_dependency_approval",
            Self::NeedsInstallConsent => "needs_install_consent",
            Self::DependencyPlanChanged => "dependency_plan_changed",
        }
    }
}

/// The approval an install or upgrade waits for, with the plan to approve. Printed as the
/// `--json` report, and carried inside the error string (`dependency_approval:<json>`) to
/// callers that print their own report (`lastdb setup`, `lastdb app upgrade`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingApproval {
    /// The plan hash to pass to `--accept-dependency-plan`; null when no dependency
    /// change needs approval.
    pub accept_dependency_plan: Option<String>,
    /// Whether `--accept-install` is also required. Absent when the plan changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accept_install_required: Option<bool>,
    /// The first app of the upgrade group; set by `lastdb app upgrade`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app: Option<String>,
    /// Every app of the upgrade group when it has more than one; set by `lastdb app upgrade`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub apps: Vec<String>,
    pub plan: DependencyPlan,
    pub state: PendingState,
}

impl PendingApproval {
    /// The hash to approve: the reported one, or the plan's own hash when the plan still
    /// changes a dependency.
    pub(crate) fn plan_hash(&self) -> Option<&str> {
        self.accept_dependency_plan.as_deref().or_else(|| {
            self.plan
                .has_dependency_changes()
                .then_some(self.plan.plan_hash.as_deref())
                .flatten()
        })
    }
}

fn adds_new_dependency(prepared: &transaction::Prepared) -> Result<bool, String> {
    let Some(prior) = &prepared.prior else {
        return Ok(false);
    };
    let prior_deps = prior.entry().dependency_requirements()?;
    let next_deps = prepared.row.entry.dependency_requirements()?;
    Ok(next_deps
        .keys()
        .any(|dep_id| !prior_deps.contains_key(dep_id)))
}

pub(super) fn approve(
    document: &DependencyPlan,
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
        PendingState::NeedsDependencyApproval
    } else {
        PendingState::NeedsInstallConsent
    };
    let pending = PendingApproval {
        accept_dependency_plan: needs_dependency_plan.then(|| hash.to_owned()),
        accept_install_required: Some(needs_install),
        app: None,
        apps: Vec::new(),
        plan: document.clone(),
        state,
    };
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
    document: &DependencyPlan,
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
        &PendingApproval {
            accept_dependency_plan: has_dependency_changes.then(|| hash.to_owned()),
            accept_install_required: None,
            app: None,
            apps: Vec::new(),
            plan: document.clone(),
            state: PendingState::DependencyPlanChanged,
        },
        message,
    )
}

fn report_pending(report: bool, pending: &PendingApproval, message: String) -> String {
    if report {
        print_pretty_json(pending);
        message
    } else {
        match serde_json::to_string(pending) {
            Ok(document) => format!("dependency_approval:{document}"),
            Err(error) => format!("{message} ({error})"),
        }
    }
}

pub(super) fn pending_error(error: &str) -> Option<PendingApproval> {
    serde_json::from_str(error.strip_prefix("dependency_approval:")?).ok()
}

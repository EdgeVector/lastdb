//! The manifest's `uninstall` step list: which version owns it, and running it.

use std::path::Path;

use serde_json::{json, Value};

use super::Held;

/// The newest version that ran `post_install` (current, then previous, then the
/// rest) owns the stop. Its `uninstall` list, if any, covers the older versions too.
pub(super) fn pick(held: &[Held]) -> Option<&Held> {
    held.iter()
        .find(|item| {
            !item
                .receipt
                .as_ref()
                .is_some_and(|receipt| receipt.inactive)
                && !item.plan.post_install.is_empty()
        })
        .filter(|item| !item.plan.uninstall.is_empty())
}

/// Run the list in the version's source tree, like the install steps. A failed
/// step is an error, and the caller has not deleted anything yet.
pub(super) fn run(app: &str, home: &Path, item: &Held) -> Result<Value, String> {
    let restricted = item
        .receipt
        .as_ref()
        .is_some_and(|receipt| receipt.listing.access.is_some());
    super::super::managed_steps::steps(
        &item.dir.join("source"),
        home,
        app,
        &item.plan.uninstall,
        restricted,
        super::super::managed_steps::StepPhase::Uninstall,
    )
    .map_err(|error| format!("app '{app}' was not removed. Its uninstall step failed: {error}"))?;
    let sha = item
        .receipt
        .as_ref()
        .map_or("unreceipted", |receipt| receipt.sha.as_str());
    let steps: Vec<String> = item
        .plan
        .uninstall
        .iter()
        .map(|step| step.argv.join(" "))
        .collect();
    Ok(json!({"sha": sha, "steps": steps}))
}

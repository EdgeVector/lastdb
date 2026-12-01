//! Publisher continuity: an installed app keeps its publisher key unless the owner accepts
//! the new key by name, or the pinned rule for former CI-published first-party apps allows it.

use super::{managed, Resolution};

fn authorized_transition(prior: &managed::ManagedReceipt, resolution: &Resolution) -> bool {
    use lastdb_node::profile::endpoints::{
        registry_ci_publisher_keys_for, registry_index_url_for, Environment,
    };
    let e = &resolution.entry;
    if !prior.trust.starts_with("pinned:")
        || !resolution.trust.starts_with("pinned:")
        || prior.app_id != e.app_id
        || prior.publisher != prior.listing.publisher_key
        || prior.listing.source != e.source
    {
        return false;
    }
    for env in [Environment::Dev, Environment::Prod] {
        let src = match (env, e.app_id.as_str()) {
            (Environment::Prod, "brain" | "lastsecrets") => {
                format!("https://github.com/EdgeVector/{}.git", e.app_id)
            }
            (Environment::Dev, "registry-daily-dev") => {
                "https://github.com/EdgeVector/lastdb-app-registry.git".into()
            }
            _ => continue,
        };
        let base = registry_index_url_for(env);
        let (owner, del) = registry_ci_publisher_keys_for(env);
        let rotated = (prior.publisher == owner && e.publisher_key == del)
            || (prior.publisher == del && e.publisher_key == owner);
        if !del.is_empty()
            && !owner.is_empty()
            && rotated
            && e.source == src
            && prior.index == base
            && resolution.index == format!("{base}/{}/api/{}.json", e.channel, e.api_version)
        {
            return true;
        }
    }
    false
}

/// Refuses a listing whose publisher key differs from the installed receipt's. The owner
/// accepts a changed key with `--accept-publisher <key>`, which must equal the key of the
/// listing exactly. The flag only comes from a person's command line for one named app.
pub(crate) fn check_publisher(
    prior: Option<&managed::ManagedReceipt>,
    resolution: &Resolution,
    accept: Option<&str>,
) -> Result<(), String> {
    let e = &resolution.entry;
    if let Some(key) = accept.filter(|key| *key != e.publisher_key) {
        return Err(format!(
            "--accept-publisher {key} is not the publisher key of the listing of '{}', which is {}; nothing was changed",
            e.app_id, e.publisher_key
        ));
    }
    let Some(r) = prior.filter(|r| r.publisher != e.publisher_key) else {
        return Ok(());
    };
    if accept.is_some() || authorized_transition(r, resolution) {
        return Ok(());
    }
    Err(format!(
        "publisher key of '{app}' changed from {} to {new}; to accept the new key, run: lastdb app upgrade {app} --accept-publisher {new}",
        r.publisher,
        app = e.app_id,
        new = e.publisher_key
    ))
}

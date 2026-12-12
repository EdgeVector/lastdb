//! Catalogue entry field checks and release-identity consistency.

use crate::list::valid_sha;
use crate::{valid_source, ListEntry};

pub(crate) fn check_release_identities(
    apps: &[ListEntry],
    releases: &[ListEntry],
) -> Result<(), String> {
    #[derive(PartialEq, Eq)]
    struct ReleaseIdentity<'a> {
        source: &'a str,
        sha: &'a str,
        publisher_key: &'a str,
    }
    let mut identities: std::collections::BTreeMap<(&str, &str), (ReleaseIdentity<'_>, bool)> =
        std::collections::BTreeMap::new();
    for entry in apps.iter().chain(releases) {
        let versioned = entry.dependencies.is_some();
        let key = (entry.app_id.as_str(), entry.app_version.as_str());
        let identity = ReleaseIdentity {
            source: entry.source.as_str(),
            sha: entry.sha.as_str(),
            publisher_key: entry.publisher_key.as_str(),
        };
        if let Some((old_identity, old_versioned)) = identities.get_mut(&key) {
            if (*old_versioned || versioned) && *old_identity != identity {
                return Err(
                    "one app version names different source or publisher identities".into(),
                );
            }
            *old_versioned |= versioned;
        } else {
            identities.insert(key, (identity, versioned));
        }
    }
    Ok(())
}

pub(crate) fn validate_entry_fields(
    list_version: u32,
    entry: &ListEntry,
    channel: &str,
    api: u32,
) -> Result<(), String> {
    use crate::DependencyRequirements as _;
    if entry.channel != channel
        || entry.api_version != api
        || entry.status != "listed"
        || !crate::valid_app_id(&entry.app_id)
        || !crate::valid_app_version(&entry.app_version)
        || !valid_sha(&entry.sha)
        || !valid_source(&entry.source)
        || entry.publisher_account.is_empty()
        || entry
            .audience
            .as_deref()
            .is_some_and(|v| v != "public" && v != "private")
        || entry
            .access
            .as_ref()
            .is_some_and(|a| !crate::access_well_formed(a))
    {
        return Err("registry list has an invalid app entry".into());
    }
    entry.dependency_requirements()?;
    if entry.indexer == Some(false)
        || entry
            .indexers
            .as_ref()
            .is_some_and(|ids| !crate::valid_dependencies(&entry.app_id, ids))
    {
        return Err("invalid signed indexer declaration".into());
    }
    if list_version == 1 && entry.dependencies.is_some() {
        return Err("versioned dependencies require registry list version 2".into());
    }
    if list_version == 1 && entry.publisher_delegation.is_some() {
        return Err("delegated publisher signatures require registry list version 2".into());
    }
    Ok(())
}

//! Publisher continuity: an installed app keeps its publisher key unless a signed,
//! unrevoked key-rotation chain connects the prior key to the listing's key or the
//! owner accepts the new key by name.

use super::{managed, Resolution};

/// Refuses a listing whose publisher key differs from the installed receipt's unless a
/// verified, unrevoked rotation path connects them or the owner passes `--accept-publisher <key>`.
pub(crate) fn check_publisher(
    prior: Option<&managed::ManagedAppReceiptFile>,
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
    if accept.is_some()
        || app_identity_crypto::has_unrevoked_rotation_path(
            &e.app_id,
            &r.publisher,
            &e.publisher_key,
            &resolution.key_rotations,
            &resolution.revocations,
        )
    {
        return Ok(());
    }
    Err(format!(
        "publisher key of '{app}' changed from {} to {new}; to accept the new key, run: lastdb app upgrade {app} --accept-publisher {new}",
        r.publisher,
        app = e.app_id,
        new = e.publisher_key
    ))
}

pub(crate) fn revocation_matches_with_rotations(
    revocation: &super::SignedAppRevocation,
    entry: &super::ListEntry,
    rotations: &[super::SignedAppKeyRotation],
    all_revocations: &[super::SignedAppRevocation],
) -> bool {
    if app_identity_crypto::revocation_matches_entry(revocation, entry) {
        return true;
    }
    if rotations.is_empty() {
        return false;
    }
    use app_identity_crypto::AppRevocationTargetType;
    let stmt = &revocation.statement;
    let key_wide = matches!(
        stmt.target.target_type,
        AppRevocationTargetType::DelegateKey | AppRevocationTargetType::PublisherKey
    );
    if stmt.app_id != entry.app_id
        || (!key_wide && stmt.channel != entry.channel)
        || (!key_wide && stmt.api_version != entry.api_version)
    {
        return false;
    }
    let target_matches = match stmt.target.target_type {
        AppRevocationTargetType::Version => entry.app_version == stmt.target.value,
        AppRevocationTargetType::Sha => entry.sha == stmt.target.value,
        AppRevocationTargetType::DelegateKey => entry
            .publisher_delegation
            .as_ref()
            .is_some_and(|d| d.delegate_key == stmt.target.value),
        AppRevocationTargetType::PublisherKey => entry.publisher_key == stmt.target.value,
    };
    if !target_matches {
        return false;
    }
    app_identity_crypto::has_unrevoked_rotation_path(
        &entry.app_id,
        &entry.publisher_key,
        &revocation.signer_key,
        rotations,
        all_revocations,
    )
}

pub(crate) fn matching_revocation_with_rotations<'a>(
    entry: &super::ListEntry,
    revocations: &'a [super::SignedAppRevocation],
    rotations: &[super::SignedAppKeyRotation],
) -> Option<&'a super::SignedAppRevocation> {
    revocations
        .iter()
        .find(|rev| revocation_matches_with_rotations(rev, entry, rotations, revocations))
}

pub(crate) fn is_entry_revoked_with_rotations(
    entry: &super::ListEntry,
    revocations: &[super::SignedAppRevocation],
    rotations: &[super::SignedAppKeyRotation],
) -> bool {
    matching_revocation_with_rotations(entry, revocations, rotations).is_some()
}

fn revocation_matches_tarball_with_rotations(
    revocation: &super::SignedAppRevocation,
    app_id: &str,
    meta: &app_identity_crypto::RegistryTarballMeta,
    rotations: &[super::SignedAppKeyRotation],
    all_revocations: &[super::SignedAppRevocation],
) -> bool {
    use app_identity_crypto::AppRevocationTargetType;
    let stmt = &revocation.statement;
    if stmt.app_id != app_id {
        return false;
    }
    let target_matches = match stmt.target.target_type {
        AppRevocationTargetType::DelegateKey => meta
            .publisher_delegation
            .as_ref()
            .is_some_and(|d| d.delegate_key == stmt.target.value),
        AppRevocationTargetType::PublisherKey => meta.publisher_key == stmt.target.value,
        AppRevocationTargetType::Version | AppRevocationTargetType::Sha => false,
    };
    if !target_matches {
        return false;
    }
    revocation.signer_key == meta.publisher_key
        || (!rotations.is_empty()
            && app_identity_crypto::has_unrevoked_rotation_path(
                app_id,
                &meta.publisher_key,
                &revocation.signer_key,
                rotations,
                all_revocations,
            ))
}

pub(crate) fn is_tarball_revoked_with_rotations(
    app_id: &str,
    meta: &app_identity_crypto::RegistryTarballMeta,
    revocations: &[super::SignedAppRevocation],
    rotations: &[super::SignedAppKeyRotation],
) -> bool {
    revocations.iter().any(|rev| {
        revocation_matches_tarball_with_rotations(rev, app_id, meta, rotations, revocations)
    })
}

/// True when `next` widens an installed app's LastDB `access` grant beyond `prior`
/// by adding an extension, expanding `read` or `write` to `"*"`, or adding a
/// cross-namespace schema outside `<app_id>/*`.
pub(crate) fn access_widened(
    prior: Option<&app_identity_crypto::Access>,
    next: Option<&app_identity_crypto::Access>,
    app_id: &str,
) -> bool {
    let Some(next) = next else {
        return false;
    };
    let Some(prior) = prior else {
        return true;
    };
    if next
        .extensions
        .iter()
        .any(|ext| !prior.extensions.contains(ext))
    {
        return true;
    }
    let own_prefix = format!("{app_id}/");
    schema_set_widened(&prior.read, &next.read, &own_prefix)
        || schema_set_widened(&prior.write, &next.write, &own_prefix)
}

fn schema_set_widened(
    prior: &app_identity_crypto::SchemaSet,
    next: &app_identity_crypto::SchemaSet,
    own_prefix: &str,
) -> bool {
    use app_identity_crypto::SchemaSet;
    match (prior, next) {
        (SchemaSet::All(_), _) => false,
        (SchemaSet::Named(_), SchemaSet::All(_)) => true,
        (SchemaSet::Named(prior_map), SchemaSet::Named(next_map)) => next_map
            .keys()
            .any(|schema| !schema.starts_with(own_prefix) && !prior_map.contains_key(schema)),
    }
}

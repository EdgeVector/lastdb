//! Publisher continuity: an installed app keeps its publisher key unless a signed,
//! unrevoked key-rotation chain connects the prior key to the listing's key or the
//! owner accepts the new key by name.

use super::{managed, Resolution};

/// Refuses a listing whose publisher key differs from the installed receipt's unless a
/// verified, unrevoked rotation path connects them or the owner passes `--accept-publisher <key>`.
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

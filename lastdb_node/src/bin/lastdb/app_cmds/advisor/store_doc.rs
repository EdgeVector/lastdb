//! Fetch and verify the signed registry store document
//! (`/store/v1/{channel}/api/{api_version}/store.signed.json`).
//!
//! The bytes are authenticated with the pinned registry list keys under the label
//! `registry.store` before they are parsed. There is no unverified or cached fallback.

use std::collections::BTreeSet;

use app_identity_crypto::{valid_app_id, verify_index_envelope, MAX_LIST_BYTES};
use app_identity_crypto::{VerifyingKey, MAX_SIGNED_INDEX_BYTES};
use lastdb_cloud_api::registry_profile::{
    valid_native_apps, valid_profile_token, MAX_PROFILE_SKILLS, MAX_PROFILE_TAGS,
};
use lastdb_cloud_api::registry_store::{
    store_base_path, store_bundle_path, StoreAppDto, StoreDocumentDto, MAX_STORE_CATEGORIES,
    STORE_KIND,
};

use super::registry::RegistryClient;

/// Fetch and verify `{channel}/api/{APP_API_VERSION}/store.signed.json`.
pub(super) fn load(client: &RegistryClient) -> Result<StoreDocumentDto, String> {
    let environment = client.environment.as_str();
    let channel = client.channel.as_str();
    fetch(client)
        .and_then(|(bytes, trust)| verified(&bytes, &trust, channel, environment))
        .map_err(|error| {
            format!("registry store for {environment}/{channel} could not be read: {error}")
        })
}

fn fetch(client: &RegistryClient) -> Result<(Vec<u8>, Vec<VerifyingKey>), String> {
    let trust = client.trust_keys()?;
    let base = client.tree_base(store_base_path())?;
    let url = format!(
        "{base}/{}",
        store_bundle_path(&client.channel, lastdb_api::APP_API_VERSION)
    );
    let bytes = client.fetch_bytes(&url, MAX_SIGNED_INDEX_BYTES as u64)?;
    Ok((bytes, trust))
}

fn verified(
    envelope: &[u8],
    trust: &[VerifyingKey],
    channel: &str,
    environment: &str,
) -> Result<StoreDocumentDto, String> {
    let bytes = verify_index_envelope(envelope, trust, STORE_KIND, MAX_LIST_BYTES)?;
    let document: StoreDocumentDto = serde_json::from_slice(&bytes)
        .map_err(|error| format!("invalid store document: {error}"))?;
    if document.kind != STORE_KIND
        || document.channel != channel
        || document.environment != environment
        || document.api_version != lastdb_api::APP_API_VERSION
    {
        return Err(
            "the document does not match the requested channel, environment and app API version"
                .into(),
        );
    }
    let expires_at = chrono::DateTime::parse_from_rfc3339(&document.expires_at)
        .map_err(|_| "the document has an invalid expires_at".to_owned())?;
    if chrono::Utc::now() > expires_at.with_timezone(&chrono::Utc) {
        return Err(format!("the document expired at {}", document.expires_at));
    }
    let mut categories = BTreeSet::new();
    if document.categories.len() > MAX_STORE_CATEGORIES
        || !document
            .categories
            .iter()
            .all(|category| valid_profile_token(&category.id) && categories.insert(&category.id))
    {
        return Err("the document has an invalid or duplicate category".into());
    }
    let mut seen = BTreeSet::new();
    for row in &document.apps {
        if !valid_app_id(&row.app_id)
            || !seen.insert(row.app_id.as_str())
            || !valid_row(row, &categories)
        {
            return Err("the document has an invalid or duplicate app row".into());
        }
    }
    Ok(document)
}

fn valid_row(row: &StoreAppDto, categories: &BTreeSet<&String>) -> bool {
    row.category
        .as_ref()
        .is_none_or(|category| categories.contains(category))
        && row.tags.len() <= MAX_PROFILE_TAGS
        && row.tags.iter().all(|tag| valid_profile_token(tag))
        && row.skills.len() <= MAX_PROFILE_SKILLS
        && valid_native_apps(&row.native_apps)
}

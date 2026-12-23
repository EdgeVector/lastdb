//! Fetch and verify the signed registry recommendation document
//! (`/recommend/v1/{channel}/api/{api_version}/recommend.signed.json`).
//!
//! The bytes are authenticated with the pinned registry list keys under the label
//! `registry.recommend` before they are parsed. There is no unverified or cached fallback.

use std::collections::BTreeSet;

use app_identity_crypto::{valid_app_id, verify_index_envelope, MAX_LIST_BYTES};
use app_identity_crypto::{VerifyingKey, MAX_SIGNED_INDEX_BYTES};
use lastdb_cloud_api::registry::{
    recommend_base_path, recommend_bundle_path, RecommendAppDto, RecommendDocumentDto,
    MAX_RECOMMEND_REASON_BYTES, MAX_RELATED_APPS, RECOMMEND_KIND,
};

use super::registry::RegistryClient;

/// Fetch and verify `{channel}/api/{APP_API_VERSION}/recommend.signed.json`.
pub(super) fn load(client: &RegistryClient) -> Result<RecommendDocumentDto, String> {
    let environment = client.environment.as_str();
    let channel = client.channel.as_str();
    fetch(client)
        .and_then(|(bytes, trust)| verified(&bytes, &trust, channel, environment))
        .map_err(|error| {
            format!(
                "registry recommendations for {environment}/{channel} could not be read: {error}"
            )
        })
}

fn fetch(client: &RegistryClient) -> Result<(Vec<u8>, Vec<VerifyingKey>), String> {
    let trust = client.trust_keys()?;
    let base = client.tree_base(recommend_base_path())?;
    let url = format!(
        "{base}/{}",
        recommend_bundle_path(&client.channel, lastdb_api::APP_API_VERSION)
    );
    let bytes = client.fetch_bytes(&url, MAX_SIGNED_INDEX_BYTES as u64)?;
    Ok((bytes, trust))
}

fn verified(
    envelope: &[u8],
    trust: &[VerifyingKey],
    channel: &str,
    environment: &str,
) -> Result<RecommendDocumentDto, String> {
    let bytes = verify_index_envelope(envelope, trust, RECOMMEND_KIND, MAX_LIST_BYTES)?;
    let document: RecommendDocumentDto = serde_json::from_slice(&bytes)
        .map_err(|error| format!("invalid recommendation document: {error}"))?;
    if document.kind != RECOMMEND_KIND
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
    let mut seen = BTreeSet::new();
    for row in &document.apps {
        if !valid_app_id(&row.app_id) || !seen.insert(row.app_id.as_str()) || !valid_row(row) {
            return Err("the document has an invalid or duplicate app row".into());
        }
    }
    Ok(document)
}

fn valid_row(row: &RecommendAppDto) -> bool {
    let mut seen = BTreeSet::new();
    row.related.len() <= MAX_RELATED_APPS
        && row.related.iter().all(|related| {
            valid_app_id(&related.app_id)
                && related.app_id != row.app_id
                && seen.insert(related.app_id.as_str())
                && !related.reason.is_empty()
                && related.reason.len() <= MAX_RECOMMEND_REASON_BYTES
                && !related.reason.chars().any(char::is_control)
        })
}

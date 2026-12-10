//! GitHub Actions OIDC token that lets the registry record the run behind a publish.

use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::profile::endpoints::environment_for_registry_api_url;
use serde_json::Value;
use std::time::Duration;

/// Request the GitHub Actions OIDC token that lets the registry record this run. Returns `None`
/// outside Actions, without `id-token: write`, for a custom registry URL, or when the published
/// commit is not the workflow commit. A failed request warns and publishes without evidence.
pub(super) async fn github_actions_ci_token(url: &str, sha: &str) -> Option<String> {
    let request_url = std::env::var("ACTIONS_ID_TOKEN_REQUEST_URL").ok()?;
    let request_token = std::env::var("ACTIONS_ID_TOKEN_REQUEST_TOKEN").ok()?;
    if std::env::var("GITHUB_SHA").ok()?.as_str() != sha {
        return None;
    }
    let env = environment_for_registry_api_url(url)?;
    let audience = format!("lastdb-app-registry:{}", env.as_str());
    match fetch_actions_token(&request_url, &request_token, &audience).await {
        Ok(token) => Some(token),
        Err(e) => {
            eprintln!("warning: GitHub Actions OIDC token unavailable; publishing without CI run evidence: {e}");
            None
        }
    }
}

async fn fetch_actions_token(
    request_url: &str,
    request_token: &str,
    audience: &str,
) -> Result<String, String> {
    let mut endpoint =
        reqwest::Url::parse(request_url).map_err(|_| "invalid OIDC request URL".to_owned())?;
    if endpoint.scheme() != "https" || endpoint.host_str().is_none() {
        return Err("OIDC request URL must use HTTPS".into());
    }
    endpoint.query_pairs_mut().append_pair("audience", audience);
    let resp = build_shared_http_client()
        .map_err(|e| format!("cannot construct HTTP client: {e}"))?
        .get(endpoint)
        .timeout(Duration::from_secs(20))
        .bearer_auth(request_token)
        .send()
        .await
        .map_err(|e| format!("OIDC token request failed: {}", e.without_url()))?;
    if !resp.status().is_success() {
        return Err(format!(
            "OIDC token request returned HTTP {}",
            resp.status()
        ));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| format!("OIDC token response is not JSON: {}", e.without_url()))?;
    body["value"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| "OIDC token response has no value".to_owned())
}

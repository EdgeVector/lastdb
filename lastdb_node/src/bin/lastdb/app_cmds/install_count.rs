//! The install count of `lastdb app install`.
//!
//! After the first install of a listed public app on this node, the node tells the registry
//! that the app was installed. The registry publishes totals only (`docs/privacy.md`).
//!
//! - Connected to LastDB Cloud with a paying account: the count goes under a temporary
//!   developer API key, issued for this one use and revoked at once, as a publish does. The
//!   registry then counts the app once for the account.
//! - Otherwise: the count carries no credential and nothing that names the node.
//!
//! Nothing is sent when usage counts are off for the home (which includes `CI`), for an
//! upgrade, a reinstall of an app that is still installed, a private app or a dev install.
//! A count that fails is dropped: it never fails or delays the result of an install.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use lastdb_cloud_api::registry_count::{
    AppCountRequest, COUNT_KIND_INSTALL, REGISTRY_APP_COUNT_PATH_TEMPLATE,
};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::profile::endpoints::{
    environment_for_registry_index_url, registry_api_url_for, Environment,
};

use crate::app_registry_index::{dependency_state, managed::InstallReceipt};

/// One count may take this long, connect to answer.
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// The apps installed before a plan runs, or nothing when that cannot be read. With nothing,
/// no install of the plan is counted.
pub(super) fn installed_before() -> Option<BTreeSet<String>> {
    dependency_state::installed_quiet()
        .ok()
        .map(|installed| installed.into_keys().collect())
}

/// Count each app of `receipts` that was not installed before and is on a public list.
pub(super) fn report_first_installs(
    home: &Path,
    before: Option<&BTreeSet<String>>,
    receipts: &[InstallReceipt],
) {
    let Some(before) = before else {
        return;
    };
    if !lastdb_node::usage::resolve(home).enabled {
        return;
    }
    for env in [Environment::Prod, Environment::Dev] {
        let apps: Vec<&str> = receipts
            .iter()
            .filter(|receipt| {
                !before.contains(&receipt.app_id)
                    && crate::origin_app::is_public_registry_receipt(receipt)
                    && environment_for_registry_index_url(&receipt.index) == Some(env)
            })
            .map(|receipt| receipt.app_id.as_str())
            .collect();
        let url = registry_api_url_for(env);
        if apps.is_empty() || url.is_empty() {
            continue;
        }
        // A home with no paying account for this environment gets no key: count without one.
        let verified = crate::cloud_cmds::with_publishing_credential(home, env, |api_key| {
            send_all(url, Some(api_key), &apps);
            Ok(())
        });
        if verified.is_err() {
            send_all(url, None, &apps);
        }
    }
}

fn send_all(url: &str, api_key: Option<&str>, apps: &[&str]) {
    for app_id in apps {
        // Dropped on failure: the install has already succeeded.
        let _ = crate::block_on("install count", send(url, api_key, app_id));
    }
}

async fn send(url: &str, api_key: Option<&str>, app_id: &str) -> Result<(), String> {
    if !crate::app_registry_index::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let path = REGISTRY_APP_COUNT_PATH_TEMPLATE.replace("{app_id}", app_id);
    let endpoint = reqwest::Url::parse(&format!("{}{path}", url.trim_end_matches('/')))
        .map_err(|_| "invalid registry URL".to_owned())?;
    if endpoint.scheme() != "https" || endpoint.host_str().is_none() {
        return Err("registry URL must use HTTPS".into());
    }
    let mut request = build_shared_http_client()
        .map_err(|e| format!("cannot construct registry HTTP client: {e}"))?
        .post(endpoint)
        .timeout(SEND_TIMEOUT)
        .json(&AppCountRequest {
            kind: COUNT_KIND_INSTALL.to_owned(),
        });
    if let Some(api_key) = api_key {
        request = request.bearer_auth(api_key);
    }
    let reply = request
        .send()
        .await
        .map_err(|_| "install count request failed".to_owned())?;
    if reply.status().is_success() {
        Ok(())
    } else {
        Err(format!("install count refused ({})", reply.status()))
    }
}

//! Owner-authenticated registry withdrawal without exporting a publishing credential.

use super::publish_credentials::{self, RegistryAuth};
use crate::app_registry_index as registry;
use crate::cli_defs::WithdrawAppArgs;
use lastdb_cloud_api::registry::{
    WithdrawAppRequest, WithdrawAppResponse, REGISTRY_APP_WITHDRAW_PATH_TEMPLATE,
};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::net_error;
use serde::Serialize;
use std::path::Path;
use std::time::Duration;

pub(super) fn run(home: &Path, args: &WithdrawAppArgs) -> Result<(), String> {
    if !registry::valid_app_id(&args.app_id) {
        return Err("invalid app_id".into());
    }
    registry::validate_channel(&args.channel)?;
    if let Some(version) = args.version.as_deref() {
        if version.is_empty() || version.len() > 128 {
            return Err("--version must be 1 to 128 characters".into());
        }
    }
    let auth = RegistryAuth {
        env: args.env.as_deref(),
        api_key: args.api_key.as_deref(),
        registry_url: args.registry_url.as_deref(),
    };
    let target = publish_credentials::resolve_target(home, &auth)?;
    let request = WithdrawAppRequest {
        channel: args.channel.clone(),
        api_version: args.api_version,
        app_version: args.version.clone(),
    };
    let reply = publish_credentials::with_registry_credential(
        home,
        &auth,
        &target,
        |credential, source| {
            crate::block_on(
                "app withdraw",
                post(&target.url, credential, source, &args.app_id, &request),
            )
        },
    )?;
    if reply.status != "withdrawn" {
        return Err("registry did not confirm withdrawal".into());
    }
    if args.json {
        super::print_pretty_json(&WithdrawOutput {
            api_version: args.api_version,
            app_id: &args.app_id,
            app_version: args.version.as_deref(),
            channel: &args.channel,
            environment: target.target_env.as_str(),
            status: &reply.status,
        });
    } else if let Some(version) = &args.version {
        println!(
            "Withdrew {} {} from {}/API {} in {}. Installed copies are unchanged.",
            args.app_id, version, args.channel, args.api_version, target.target_env
        );
    } else {
        println!(
            "Withdrew {} from {}/API {} in {}. Installed copies are unchanged.",
            args.app_id, args.channel, args.api_version, target.target_env
        );
    }
    Ok(())
}

async fn post(
    url: &str,
    credential: &str,
    source: &str,
    app_id: &str,
    request: &WithdrawAppRequest,
) -> Result<WithdrawAppResponse, String> {
    let path = REGISTRY_APP_WITHDRAW_PATH_TEMPLATE.replace("{app_id}", app_id);
    let endpoint = reqwest::Url::parse(&format!("{}{path}", url.trim_end_matches('/')))
        .map_err(|_| "invalid registry URL".to_owned())?;
    if endpoint.scheme() != "https" || endpoint.host_str().is_none() {
        return Err("registry URL must use HTTPS".into());
    }
    let response = build_shared_http_client()
        .map_err(|e| format!("cannot construct registry HTTP client: {e}"))?
        .post(endpoint.clone())
        .timeout(Duration::from_secs(120))
        .bearer_auth(credential)
        .json(request)
        .send()
        .await
        .map_err(net_error::context("registry withdrawal request", &endpoint))?;
    publish_credentials::read_registry_json(
        "registry withdrawal",
        response,
        &endpoint,
        source,
        None,
    )
    .await
}

/// What `lastdb app withdraw --json` prints. Fields are in sorted order, the key order the
/// output had when it was built as a JSON object. `app_version` is present only when one
/// version was withdrawn.
#[derive(Serialize)]
struct WithdrawOutput<'a> {
    api_version: u32,
    app_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    app_version: Option<&'a str>,
    channel: &'a str,
    environment: &'static str,
    status: &'a str,
}

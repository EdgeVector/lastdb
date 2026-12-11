//! Owner-authenticated registry withdrawal without exporting a publishing credential.

use super::publish_credentials::{self, RegistryAuth};
use crate::app_registry_index as registry;
use crate::cli_defs::WithdrawAppArgs;
use lastdb_cloud_api::registry::{
    WithdrawAppRequest, WithdrawAppResponse, REGISTRY_APP_WITHDRAW_PATH_TEMPLATE,
};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use serde_json::json;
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
        let mut out = json!({
            "app_id": args.app_id,
            "environment": target.target_env.as_str(),
            "channel": args.channel,
            "api_version": args.api_version,
            "status": reply.status,
        });
        if let Some(version) = &args.version {
            out["app_version"] = json!(version);
        }
        super::print_pretty_json(&out);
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
        .map_err(|e| {
            format!(
                "registry withdrawal request failed: {}",
                lastdb_node::net_error::describe(&e, endpoint.as_str())
            )
        })?;
    let value = publish_credentials::read_registry_json(
        "registry withdrawal",
        response,
        &endpoint,
        source,
        None,
    )
    .await?;
    serde_json::from_value(value)
        .map_err(|e| format!("registry withdrawal response did not match contract: {e}"))
}

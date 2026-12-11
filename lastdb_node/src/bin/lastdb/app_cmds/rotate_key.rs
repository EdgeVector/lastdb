//! Root-signed app publisher key rotation (`lastdb app rotate-key`).

use super::publish_credentials::{self, RegistryAuth};
use crate::app_registry_index as registry;
use crate::cli_defs::RotateKeyArgs;
use app_identity_crypto::{sign_key_rotation, verifying_key_from_base64};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use lastdb_cloud_api::registry::{
    RotateAppKeyRequest, RotateAppKeyResponse, REGISTRY_APP_ROTATE_KEY_PATH_TEMPLATE,
};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use serde_json::json;
use std::path::Path;
use std::time::Duration;

fn validate_new_key(raw: &str) -> Result<(), String> {
    let vk = verifying_key_from_base64(raw).map_err(|e| format!("invalid --new-key: {e}"))?;
    if BASE64.encode(vk.as_bytes()) != raw {
        return Err("--new-key must be canonical base64".into());
    }
    Ok(())
}

pub(super) fn run(home: &Path, args: &RotateKeyArgs) -> Result<(), String> {
    if !registry::valid_app_id(&args.app_id) {
        return Err("invalid app_id".into());
    }
    validate_new_key(&args.new_key)?;
    let auth = RegistryAuth {
        env: args.env.as_deref(),
        api_key: args.api_key.as_deref(),
        registry_url: args.registry_url.as_deref(),
    };
    let target = publish_credentials::resolve_target(home, &auth)?;
    let root_key = publish_credentials::publisher_signing_key(home, args.key_file.as_deref())?;
    let request = sign_key_rotation(&root_key, &args.app_id, &args.new_key)?;
    let reply = publish_credentials::with_registry_credential(
        home,
        &auth,
        &target,
        |credential, source| {
            crate::block_on(
                "app rotate-key",
                post(&target.url, credential, source, &args.app_id, &request),
            )
        },
    )?;
    if reply.app_id != args.app_id {
        return Err("registry returned mismatched app_id for key rotation".into());
    }
    if args.json {
        super::print_pretty_json(&json!({
            "app_id": reply.app_id,
            "environment": target.target_env.as_str(),
            "old_publisher_key": request.old_publisher_key,
            "new_publisher_key": request.new_publisher_key,
            "key_id": reply.key_id,
            "rotated_at": reply.rotated_at,
        }));
    } else {
        println!(
            "Rotated root publisher key for {} in {} (key_id: {}).",
            reply.app_id, target.target_env, reply.key_id
        );
    }
    Ok(())
}

async fn post(
    url: &str,
    credential: &str,
    source: &str,
    app_id: &str,
    request: &RotateAppKeyRequest,
) -> Result<RotateAppKeyResponse, String> {
    let path = REGISTRY_APP_ROTATE_KEY_PATH_TEMPLATE.replace("{app_id}", app_id);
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
                "registry key rotation request failed: {}",
                lastdb_node::net_error::describe(&e, endpoint.as_str())
            )
        })?;
    let value = publish_credentials::read_registry_json(
        "registry key rotation",
        response,
        &endpoint,
        source,
        None,
    )
    .await?;
    serde_json::from_value(value)
        .map_err(|e| format!("registry key rotation response did not match contract: {e}"))
}

//! Root-signed app publisher key rotation (`lastdb app rotate-key`).

use super::publish_credentials::{self, RegistryAuth};
use crate::app_registry_index as registry;
use crate::cli_defs::RotateKeyArgs;
use app_identity_crypto::{sign_key_rotation, verify_key_rotation};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use lastdb_api::cli::app::AppRotateKeyJson;
use lastdb_cloud_api::registry::{
    RotateAppKeyRequest, RotateAppKeyResponse, REGISTRY_APP_KEY_ROTATIONS_PATH_TEMPLATE,
};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::net_error;
use std::path::Path;
use std::time::Duration;

pub(super) fn run(home: &Path, args: &RotateKeyArgs) -> Result<(), String> {
    if !registry::valid_app_id(&args.app_id) {
        return Err("invalid app_id".into());
    }
    let auth = RegistryAuth {
        env: args.env.as_deref(),
        api_key: args.api_key.as_deref(),
        registry_url: args.registry_url.as_deref(),
    };
    let target = publish_credentials::resolve_target(home, &auth)?;
    let root_key = publish_credentials::publisher_signing_key(home, args.key_file.as_deref())?;
    let new_key = publish_credentials::publisher_signing_key(home, Some(&args.new_key_file))?;
    let reply = publish_credentials::with_registry_credential(
        home,
        &auth,
        &target,
        |credential, source| {
            let owned = crate::block_on(
                "app owner read",
                publish_credentials::get_owned_app(&target.url, credential, source, &args.app_id),
            )?;
            // Each rotation of an app is one more than the last the registry holds.
            let version = owned
                .key_rotations
                .iter()
                .filter_map(|record| verify_key_rotation(record).ok())
                .map(|rotation| rotation.version)
                .max()
                .unwrap_or(0)
                + 1;
            let request = sign_key_rotation(&root_key, &new_key, &args.app_id, version)?;
            crate::block_on(
                "app rotate-key",
                post(&target.url, credential, source, &args.app_id, &request),
            )
        },
    )?;
    if reply.app_id != args.app_id {
        return Err("registry returned mismatched app_id for key rotation".into());
    }
    let old_publisher_key = BASE64.encode(root_key.verifying_key().as_bytes());
    let new_publisher_key = BASE64.encode(new_key.verifying_key().as_bytes());
    if args.json {
        super::print_pretty_json(&AppRotateKeyJson {
            app_id: reply.app_id,
            environment: target.target_env.as_str().to_owned(),
            key_id: reply.key_id,
            new_publisher_key,
            old_publisher_key,
            rotated_at: reply.rotated_at,
        });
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
    let path = REGISTRY_APP_KEY_ROTATIONS_PATH_TEMPLATE.replace("{app_id}", app_id);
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
        .map_err(net_error::context(
            "registry key rotation request",
            &endpoint,
        ))?;
    publish_credentials::read_registry_json::<lastdb_cloud_api::route::RegistryRotateKeyRoute>(
        "registry key rotation",
        response,
        &endpoint,
        source,
        None,
    )
    .await
}

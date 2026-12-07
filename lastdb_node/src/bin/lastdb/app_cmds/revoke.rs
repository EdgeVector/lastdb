//! Root-signed app revocation (`lastdb app revoke`) for compromised releases or keys.

use super::publish_credentials::{self, RegistryAuth};
use crate::app_registry_index as registry;
use crate::cli_defs::{RevokeAppArgs, RevokeTargetArgs};
use app_identity_crypto::{
    sign_revocation, AppRevocationTarget, AppRevocationTargetType, SignedAppRevocation,
    MAX_REVOCATION_REASON_LEN,
};
use exemem_cloud_api::registry::{RevokeAppResponse, REGISTRY_APP_REVOKE_PATH_TEMPLATE};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use serde_json::json;
use std::path::Path;
use std::time::Duration;

fn build_target(target: &RevokeTargetArgs) -> Result<AppRevocationTarget, String> {
    if let Some(version) = &target.version {
        Ok(AppRevocationTarget {
            target_type: AppRevocationTargetType::Version,
            value: version.clone(),
        })
    } else if let Some(sha) = &target.sha {
        Ok(AppRevocationTarget {
            target_type: AppRevocationTargetType::Sha,
            value: sha.clone(),
        })
    } else if let Some(delegate_key) = &target.delegate_key {
        Ok(AppRevocationTarget {
            target_type: AppRevocationTargetType::DelegateKey,
            value: delegate_key.clone(),
        })
    } else if let Some(publisher_key) = &target.publisher_key {
        Ok(AppRevocationTarget {
            target_type: AppRevocationTargetType::PublisherKey,
            value: publisher_key.clone(),
        })
    } else {
        Err("specify one of --version, --sha, --delegate-key, or --publisher-key".into())
    }
}

pub(super) fn run(home: &Path, args: &RevokeAppArgs) -> Result<(), String> {
    if !registry::valid_app_id(&args.app_id) {
        return Err("invalid app_id".into());
    }
    registry::validate_channel(&args.channel)?;
    if let Some(reason) = args.reason.as_deref() {
        if reason.len() > MAX_REVOCATION_REASON_LEN {
            return Err(format!(
                "--reason must be at most {MAX_REVOCATION_REASON_LEN} bytes"
            ));
        }
        if reason.chars().any(char::is_control) {
            return Err("--reason must not contain control characters".into());
        }
    }
    let revocation_target = build_target(&args.target)?;
    let auth = RegistryAuth {
        env: args.env.as_deref(),
        api_key: args.api_key.as_deref(),
        registry_url: args.registry_url.as_deref(),
    };
    let target = publish_credentials::resolve_target(home, &auth)?;
    let root_key = publish_credentials::publisher_signing_key(home, args.key_file.as_deref())?;
    let revoked_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let signed = sign_revocation(
        &root_key,
        &args.app_id,
        &args.channel,
        args.api_version,
        revocation_target,
        args.reason.as_deref(),
        &revoked_at,
    )?;
    let reply = publish_credentials::with_registry_credential(
        home,
        &auth,
        &target,
        |credential, source| {
            crate::block_on(
                "app revoke",
                post(&target.url, credential, source, &args.app_id, &signed),
            )
        },
    )?;
    if reply.status != "revoked" {
        return Err("registry did not confirm revocation".into());
    }
    if args.json {
        super::print_pretty_json(&json!({
            "app_id": args.app_id,
            "environment": target.target_env.as_str(),
            "channel": args.channel,
            "api_version": args.api_version,
            "target": signed.statement.target,
            "reason": signed.statement.reason,
            "revoked_at": signed.statement.revoked_at,
            "signer_key": signed.signer_key,
            "status": reply.status,
        }));
    } else {
        println!(
            "Revoked {} {} '{}' from {}/API {} in {}.",
            args.app_id,
            signed.statement.target.target_type.as_str(),
            signed.statement.target.value,
            args.channel,
            args.api_version,
            target.target_env
        );
    }
    Ok(())
}

async fn post(
    url: &str,
    credential: &str,
    source: &str,
    app_id: &str,
    request: &SignedAppRevocation,
) -> Result<RevokeAppResponse, String> {
    let path = REGISTRY_APP_REVOKE_PATH_TEMPLATE.replace("{app_id}", app_id);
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
        .map_err(|e| format!("registry revocation request failed: {}", e.without_url()))?;
    let value = publish_credentials::read_registry_json(
        "registry revocation",
        response,
        &endpoint,
        source,
        None,
    )
    .await?;
    serde_json::from_value(value)
        .map_err(|e| format!("registry revocation response did not match contract: {e}"))
}

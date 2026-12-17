//! Root-signed app revocation (`lastdb app revoke`) for compromised releases or keys.

use super::publish_credentials::{self, RegistryAuth};
use crate::app_registry_index as registry;
use crate::cli_defs::{RevokeAppArgs, RevokeTargetArgs};
use app_identity_crypto::{
    sign_revocation, AppRevocationTarget, AppRevocationTargetType, SignedAppRevocation,
    MAX_REVOCATION_REASON_LEN,
};
use lastdb_api::cli::app::{AppRevokeJson, AppRevokeTargetJson};
use lastdb_cloud_api::registry::{RevokeAppResponse, REGISTRY_APP_REVOKE_PATH_TEMPLATE};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::net_error;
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

fn validate_reason(reason: Option<&str>) -> Result<(), String> {
    let Some(reason) = reason else {
        return Ok(());
    };
    if reason.len() > MAX_REVOCATION_REASON_LEN {
        return Err(format!(
            "--reason must be at most {MAX_REVOCATION_REASON_LEN} bytes"
        ));
    }
    if reason.chars().any(char::is_control) {
        return Err("--reason must not contain control characters".into());
    }
    Ok(())
}

fn target_channels<'a>(
    explicit: Option<&'a str>,
    target: &AppRevocationTarget,
) -> Result<Vec<&'a str>, String> {
    if let Some(ch) = explicit {
        registry::validate_channel(ch)?;
        return Ok(vec![ch]);
    }
    match target.target_type {
        AppRevocationTargetType::DelegateKey | AppRevocationTargetType::PublisherKey => {
            Ok(vec!["stable", "next"])
        }
        AppRevocationTargetType::Version | AppRevocationTargetType::Sha => Ok(vec!["next"]),
        AppRevocationTargetType::Unknown(_) => Err("unsupported revocation target type".into()),
    }
}

fn post_signed_revocations(
    url: &str,
    credential: &str,
    source: &str,
    app_id: &str,
    signed_list: &[app_identity_crypto::SignedAppRevocation],
) -> Result<String, String> {
    let multi = signed_list.len() > 1;
    let mut status = String::new();
    let mut succeeded = Vec::new();
    let mut failures = Vec::new();
    for signed in signed_list {
        let ch = signed.statement.channel.as_str();
        match crate::block_on("app revoke", post(url, credential, source, app_id, signed)) {
            Ok(reply) if reply.status == "revoked" => {
                status = reply.status;
                succeeded.push(ch);
            }
            Ok(_) => {
                let msg = "registry did not confirm revocation";
                failures.push(if multi {
                    format!("{ch}: {msg}")
                } else {
                    msg.to_owned()
                });
            }
            Err(err) => {
                failures.push(if multi { format!("{ch}: {err}") } else { err });
            }
        }
    }
    if !failures.is_empty() {
        if succeeded.is_empty() {
            return Err(if failures.len() == 1 {
                failures.remove(0)
            } else {
                format!("revocation failed ({})", failures.join("; "))
            });
        }
        return Err(format!(
            "revocation succeeded on [{}] but failed on {}",
            succeeded.join(", "),
            failures.join("; ")
        ));
    }
    Ok(status)
}

pub(super) fn run(home: &Path, args: &RevokeAppArgs) -> Result<(), String> {
    if !registry::valid_app_id(&args.app_id) {
        return Err("invalid app_id".into());
    }
    validate_reason(args.reason.as_deref())?;
    let revocation_target = build_target(&args.target)?;
    let channels = target_channels(args.channel.as_deref(), &revocation_target)?;
    let auth = RegistryAuth {
        env: args.env.as_deref(),
        api_key: args.api_key.as_deref(),
        registry_url: args.registry_url.as_deref(),
    };
    let target = publish_credentials::resolve_target(home, &auth)?;
    let root_key = publish_credentials::publisher_signing_key(home, args.key_file.as_deref())?;
    let revoked_at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let mut signed_list = Vec::with_capacity(channels.len());
    for &ch in &channels {
        signed_list.push(sign_revocation(
            &root_key,
            &args.app_id,
            ch,
            args.api_version,
            revocation_target.clone(),
            args.reason.as_deref(),
            &revoked_at,
        )?);
    }
    let last_status = publish_credentials::with_registry_credential(
        home,
        &auth,
        &target,
        |credential, source| {
            post_signed_revocations(&target.url, credential, source, &args.app_id, &signed_list)
        },
    )?;
    let first = &signed_list[0];
    if args.json {
        super::print_pretty_json(&AppRevokeJson {
            api_version: args.api_version,
            app_api_version: Some(args.api_version),
            app_id: args.app_id.clone(),
            channel: channels[0].to_owned(),
            channels: channels.iter().map(|&ch| ch.to_owned()).collect(),
            environment: target.target_env.as_str().to_owned(),
            reason: first.statement.reason.clone(),
            revoked_at: first.statement.revoked_at.clone(),
            signer_key: first.signer_key.clone(),
            status: last_status,
            target: AppRevokeTargetJson {
                target_type: first.statement.target.target_type.as_str().to_owned(),
                value: first.statement.target.value.clone(),
            },
        });
    } else {
        println!(
            "Revoked {} {} '{}' from {}/API {} in {}.",
            args.app_id,
            first.statement.target.target_type.as_str(),
            first.statement.target.value,
            channels.join(", "),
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
        .map_err(net_error::context("registry revocation request", &endpoint))?;
    publish_credentials::read_registry_json::<lastdb_cloud_api::route::RegistryRevokeRoute>(
        "registry revocation",
        response,
        &endpoint,
        source,
        None,
    )
    .await
}

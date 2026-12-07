//! Source tarball creation, signing, and upload during `lastdb app publish`.

use super::interface_publish::git;
use super::publish_credentials::{self, RegistryTarget};
use app_identity_crypto::{canonicalize, sign, sign_tarball, PublisherDelegation, SigningKey};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

pub(super) fn sign_publish_payload(
    payload: &mut Value,
    publisher_key: &str,
    signing_key: &SigningKey,
) -> Result<(), String> {
    let mut stmt = payload
        .as_object()
        .ok_or("invalid publish payload")?
        .clone();
    stmt.remove("description");
    let sig = sign(
        signing_key,
        &canonicalize(&Value::Object(stmt)).map_err(|e| e.to_string())?,
    );
    payload["publisher_key"] = json!(publisher_key);
    payload["publisher_sig"] = json!(BASE64.encode(sig));
    Ok(())
}

pub(super) struct TarballSigner<'a> {
    pub(super) publisher_key: &'a str,
    pub(super) signing_key: &'a SigningKey,
    pub(super) delegation: Option<&'a PublisherDelegation>,
}

enum TarballUploadOutcome {
    Uploaded,
    Unsupported,
}

async fn post_tarball(
    url: &str,
    api_key: &str,
    key_source: &str,
    app_id: &str,
    req: &lastdb_cloud_api::registry::UploadTarballRequest,
) -> Result<TarballUploadOutcome, String> {
    if !crate::app_registry_index::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let path =
        lastdb_cloud_api::registry::REGISTRY_APP_TARBALLS_PATH_TEMPLATE.replace("{app_id}", app_id);
    let endpoint = reqwest::Url::parse(&format!("{}{path}", url.trim_end_matches('/')))
        .map_err(|_| "invalid registry URL".to_owned())?;
    if endpoint.scheme() != "https" || endpoint.host_str().is_none() {
        return Err("registry URL must use HTTPS".into());
    }
    let resp = build_shared_http_client()
        .map_err(|e| format!("cannot construct registry HTTP client: {e}"))?
        .post(endpoint.clone())
        .timeout(Duration::from_secs(120))
        .bearer_auth(api_key)
        .json(req)
        .send()
        .await
        .map_err(|e| format!("registry tarball upload failed: {}", e.without_url()))?;
    if resp.status().is_redirection() || resp.url() != &endpoint {
        return Err("registry tarball upload request redirected unexpectedly".into());
    }
    if resp.status().as_u16() == 404 {
        return Ok(TarballUploadOutcome::Unsupported);
    }
    let app_ctx = json!({ "app_id": app_id });
    let body = publish_credentials::read_registry_json(
        "registry tarball upload",
        resp,
        &endpoint,
        key_source,
        Some((url, api_key, &app_ctx)),
    )
    .await?;
    let _: lastdb_cloud_api::registry::UploadTarballResponse = serde_json::from_value(body)
        .map_err(|e| format!("registry tarball response did not match contract: {e}"))?;
    Ok(TarballUploadOutcome::Uploaded)
}

fn create_source_tarball(manifest: &Path, sha: &str) -> Result<Option<(Vec<u8>, String)>, String> {
    let canonical = manifest.canonicalize().map_err(|e| e.to_string())?;
    let root = PathBuf::from(git(
        canonical.parent().ok_or("manifest parent is missing")?,
        &["rev-parse", "--show-toplevel"],
    )?);
    let out = Command::new("git")
        .arg("-C")
        .arg(&root)
        .args(["archive", "--format=tar.gz", sha])
        .output()
        .map_err(|e| e.to_string())?;
    if !out.status.success() {
        return Err("git archive --format=tar.gz failed".into());
    }
    if out.stdout.len() > lastdb_cloud_api::registry::MAX_APP_TARBALL_BYTES {
        eprintln!(
            "note: source archive ({} bytes) exceeds 5 MiB registry mirror limit; skipping tarball upload",
            out.stdout.len()
        );
        return Ok(None);
    }
    let digest = fold_db::hex::sha256_hex(&out.stdout);
    Ok(Some((out.stdout, digest)))
}

pub(super) fn upload_root(
    manifest: &Path,
    target: &RegistryTarget,
    cred: (&str, &str),
    payload: &Value,
    signing_key: &SigningKey,
) -> Result<bool, String> {
    let publisher_key = BASE64.encode(signing_key.verifying_key().as_bytes());
    let signer = TarballSigner {
        publisher_key: &publisher_key,
        signing_key,
        delegation: None,
    };
    upload_source_tarball(manifest, target, cred.0, cred.1, payload, &signer)
}

pub(super) fn upload_source_tarball(
    manifest: &Path,
    target: &RegistryTarget,
    api_key: &str,
    key_source: &str,
    payload: &Value,
    signer: &TarballSigner<'_>,
) -> Result<bool, String> {
    let app_id = payload["app_id"]
        .as_str()
        .ok_or("publish payload missing app_id")?;
    let sha = payload["sha"]
        .as_str()
        .ok_or("publish payload missing sha")?;
    let Some((bytes, tarball_sha256)) = create_source_tarball(manifest, sha)? else {
        return Ok(false);
    };
    let size = bytes.len() as u64;
    let publisher_sig = sign_tarball(signer.signing_key, app_id, sha, &tarball_sha256, size)?;
    let req = lastdb_cloud_api::registry::UploadTarballRequest {
        sha: sha.to_owned(),
        tarball_b64: BASE64.encode(&bytes),
        tarball_sha256,
        size,
        audience: payload
            .get("audience")
            .and_then(Value::as_str)
            .map(str::to_owned),
        publisher_key: signer.publisher_key.to_owned(),
        publisher_delegation: signer.delegation.cloned(),
        publisher_sig,
    };
    let outcome = crate::block_on(
        "app tarball upload",
        post_tarball(&target.url, api_key, key_source, app_id, &req),
    )?;
    if matches!(outcome, TarballUploadOutcome::Unsupported) {
        eprintln!(
            "note: registry does not support source tarball upload yet (HTTP 404); proceeding with git-only listing"
        );
        return Ok(false);
    }
    Ok(true)
}

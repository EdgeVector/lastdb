//! Source tarball creation, signing, and upload during `lastdb app publish`.

use super::interface_publish::git;
use super::publish_credentials::{self, RegistryTarget};
use app_identity_crypto::{sign_release, sign_tarball, PublisherDelegation, SigningKey};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use lastdb_cloud_api::registry::{AppReleaseStatement, PublishAppRequest};
use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::net_error;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

/// A release statement, signed, with the publish request that carries its exact bytes.
pub(super) struct PublishPayload {
    pub(super) statement: AppReleaseStatement,
    pub(super) request: PublishAppRequest,
}

impl std::ops::Deref for PublishPayload {
    type Target = AppReleaseStatement;

    fn deref(&self) -> &AppReleaseStatement {
        &self.statement
    }
}

/// Sign the release statement under `app.release` and build the publish request.
/// Returns the payload and the exact bytes that were signed.
pub(super) fn sign_publish_payload(
    statement: AppReleaseStatement,
    publisher_key: &str,
    signing_key: &SigningKey,
) -> Result<(PublishPayload, Vec<u8>), String> {
    let (request, bytes) = sign_release(&statement, publisher_key, signing_key)?;
    Ok((PublishPayload { statement, request }, bytes))
}

pub(super) struct TarballSigner<'a> {
    pub(super) publisher_key: &'a str,
    pub(super) signing_key: &'a SigningKey,
    pub(super) delegation: Option<&'a PublisherDelegation>,
}

async fn post_tarball(
    url: &str,
    api_key: &str,
    key_source: &str,
    app_id: &str,
    req: &lastdb_cloud_api::registry::UploadTarballRequest,
) -> Result<(), String> {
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
        .map_err(net_error::context("registry tarball upload", &endpoint))?;
    if resp.status().is_redirection() || resp.url() != &endpoint {
        return Err("registry tarball upload request redirected unexpectedly".into());
    }
    let _: lastdb_cloud_api::registry::UploadTarballResponse =
        publish_credentials::read_registry_json::<
            lastdb_cloud_api::route::RegistryUploadTarballRoute,
        >(
            "registry tarball upload",
            resp,
            &endpoint,
            key_source,
            Some((url, api_key, app_id)),
        )
        .await?;
    Ok(())
}

pub(super) fn create_source_tarball(
    manifest: &Path,
    sha: &str,
) -> Result<(Vec<u8>, String), String> {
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
        return Err(format!(
            "source archive ({} bytes) exceeds 5 MiB registry limit",
            out.stdout.len()
        ));
    }
    let digest = fold_db::hex::sha256_hex(&out.stdout);
    Ok((out.stdout, digest))
}

/// The source archive of the listed commit, checked the way the registry checks it.
pub(super) struct PreparedTarball {
    pub(super) bytes: Vec<u8>,
    pub(super) sha256: String,
    pub(super) size: u64,
    app_id: String,
    sha: String,
}

impl PreparedTarball {
    pub(super) fn sign(&self, signing_key: &SigningKey) -> Result<String, String> {
        sign_tarball(
            signing_key,
            &self.app_id,
            &self.sha,
            &self.sha256,
            self.size,
        )
    }
}

pub(super) fn prepare_tarball(
    manifest: &Path,
    payload: &AppReleaseStatement,
) -> Result<PreparedTarball, String> {
    let (app_id, sha, version) = (&payload.app_id, &payload.sha, &payload.app_version);
    let (bytes, sha256) = create_source_tarball(manifest, sha)?;
    crate::app_registry_index::preflight_tarball(&bytes, app_id, version)?;
    let size = bytes.len() as u64;
    Ok(PreparedTarball {
        bytes,
        sha256,
        size,
        app_id: app_id.to_owned(),
        sha: sha.to_owned(),
    })
}

pub(super) fn upload_source_tarball(
    manifest: &Path,
    target: &RegistryTarget,
    api_key: &str,
    key_source: &str,
    payload: &AppReleaseStatement,
    signer: &TarballSigner<'_>,
) -> Result<(), String> {
    let (app_id, sha) = (&payload.app_id, &payload.sha);
    let tarball = prepare_tarball(manifest, payload)?;
    let publisher_sig = tarball.sign(signer.signing_key)?;
    let req = lastdb_cloud_api::registry::UploadTarballRequest {
        sha: sha.to_owned(),
        tarball_b64: BASE64.encode(&tarball.bytes),
        tarball_sha256: tarball.sha256.clone(),
        size: tarball.size,
        audience: payload
            .audience
            .as_deref()
            .map(lastdb_cloud_api::registry_tarball::TarballAudience::try_from)
            .transpose()?,
        publisher_key: signer.publisher_key.to_owned(),
        publisher_delegation: signer.delegation.cloned(),
        publisher_sig,
    };
    crate::block_on(
        "app tarball upload",
        post_tarball(&target.url, api_key, key_source, app_id, &req),
    )
}

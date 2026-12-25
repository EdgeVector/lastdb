//! The app profile of `lastdb app publish`: how the app appears in the store.
//!
//! The profile is read from the manifest (display name, category, tags, native-app links and
//! skills), signed with the key that signs the release, and stored by the registry for the
//! app. It is not part of a release, so a node never needs it to install the app.

use super::publish_credentials::{self, RegistryAuth, RegistryTarget};
use super::publish_key;
use super::publish_tarball::TarballSigner;
use super::PublishArgs;
use app_identity_crypto::{canonicalize, sign_labeled};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use lastdb_api::cli::app::AppPublishJson;
use lastdb_api::local::{AppManifest, NativeAppLink};
use lastdb_cloud_api::registry_profile::{
    valid_native_apps, valid_profile_token, AppProfileStatement, NativeAppLinkDto,
    ProfileSkillDto, PublishProfileRequest, APP_PROFILE_KIND, MAX_PROFILE_DISPLAY_NAME_BYTES,
    MAX_PROFILE_NATIVE_APPS, MAX_PROFILE_SKILLS, MAX_PROFILE_SKILL_DESCRIPTION_BYTES,
    MAX_PROFILE_SKILL_NAME_BYTES, MAX_PROFILE_TAGS, MAX_PROFILE_URL_BYTES,
    REGISTRY_APP_PROFILE_PATH_TEMPLATE,
};
use lastdb_cloud_api::route::RegistryPublishProfileRoute;
use lastdb_node::cloud_backup_client::build_shared_http_client;
use lastdb_node::net_error;
use std::path::Path;
use std::time::Duration;

fn plain(text: &str, limit: usize) -> bool {
    !text.is_empty() && text.len() <= limit && !text.chars().any(char::is_control)
}

/// Read the manifest at `path` and build its unsigned profile. A profile the registry would
/// refuse for its shape is refused here, before anything is sent.
pub(super) fn from_manifest_file(path: &Path) -> Result<AppProfileStatement, String> {
    let raw = std::fs::read(path).map_err(|e| e.to_string())?;
    from_manifest(&crate::app_registry_index::managed_manifest::parse_manifest(&raw)?)
}

/// The manifest's native-app links as the profile holds them: sorted by platform.
fn native_apps(links: &[NativeAppLink]) -> Result<Vec<NativeAppLinkDto>, String> {
    let mut links: Vec<NativeAppLinkDto> = links
        .iter()
        .map(|link| NativeAppLinkDto {
            platform: link.platform.clone(),
            url: link.url.clone(),
        })
        .collect();
    links.sort_by(|a, b| a.platform.cmp(&b.platform));
    if !valid_native_apps(&links) {
        return Err(format!(
            "metadata.native_apps holds at most {MAX_PROFILE_NATIVE_APPS} links, one for each \
             platform: a platform id (for example ios or macos) and an https:// address of at \
             most {MAX_PROFILE_URL_BYTES} bytes with no spaces"
        ));
    }
    Ok(links)
}

fn from_manifest(manifest: &AppManifest) -> Result<AppProfileStatement, String> {
    let metadata = &manifest.metadata;
    let display_name = metadata.display_name.trim();
    if !plain(display_name, MAX_PROFILE_DISPLAY_NAME_BYTES) {
        return Err(format!(
            "metadata.display_name must be 1 to {MAX_PROFILE_DISPLAY_NAME_BYTES} bytes of plain text"
        ));
    }
    if let Some(category) = &metadata.category {
        if !valid_profile_token(category) {
            return Err(format!(
                "metadata.category '{category}' is not a category id (lower-case letters, digits and '-')"
            ));
        }
    }
    let mut tags = metadata.tags.clone();
    tags.sort();
    tags.dedup();
    if tags.len() > MAX_PROFILE_TAGS {
        return Err(format!(
            "metadata.tags holds at most {MAX_PROFILE_TAGS} tags"
        ));
    }
    if let Some(tag) = tags.iter().find(|tag| !valid_profile_token(tag)) {
        return Err(format!(
            "metadata.tags: '{tag}' is not a tag (1 to 24 lower-case letters, digits or '-')"
        ));
    }
    if manifest.skills.len() > MAX_PROFILE_SKILLS {
        return Err(format!(
            "the manifest holds at most {MAX_PROFILE_SKILLS} skills"
        ));
    }
    let mut skills = Vec::with_capacity(manifest.skills.len());
    for (name, skill) in &manifest.skills {
        let description = skill.description.trim();
        if !plain(name, MAX_PROFILE_SKILL_NAME_BYTES)
            || description.len() > MAX_PROFILE_SKILL_DESCRIPTION_BYTES
            || description.chars().any(char::is_control)
        {
            return Err(format!(
                "skill '{name}': the name must be 1 to {MAX_PROFILE_SKILL_NAME_BYTES} bytes and the \
                 description at most {MAX_PROFILE_SKILL_DESCRIPTION_BYTES} bytes, both plain text"
            ));
        }
        skills.push(ProfileSkillDto {
            name: name.clone(),
            description: description.to_owned(),
        });
    }
    Ok(AppProfileStatement {
        kind: APP_PROFILE_KIND.to_owned(),
        app_id: manifest.app_id.clone(),
        display_name: display_name.to_owned(),
        category: metadata.category.clone(),
        tags,
        skills,
        native_apps: native_apps(&metadata.native_apps)?,
        publisher_delegation: None,
    })
}

/// Sign `statement` under `app.profile` with the signer of the release.
fn sign(
    mut statement: AppProfileStatement,
    signer: &TarballSigner<'_>,
) -> Result<PublishProfileRequest, String> {
    statement.publisher_delegation = signer.delegation.cloned();
    let value = serde_json::to_value(&statement).map_err(|e| e.to_string())?;
    let bytes = canonicalize(&value).map_err(|e| e.to_string())?;
    Ok(PublishProfileRequest {
        statement: BASE64.encode(&bytes),
        publisher_key: signer.publisher_key.to_owned(),
        publisher_sig: sign_labeled(signer.signing_key, APP_PROFILE_KIND, &bytes),
    })
}

async fn post(
    url: &str,
    api_key: &str,
    key_source: &str,
    app_id: &str,
    request: &PublishProfileRequest,
) -> Result<String, String> {
    if !crate::app_registry_index::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let path = REGISTRY_APP_PROFILE_PATH_TEMPLATE.replace("{app_id}", app_id);
    let endpoint = reqwest::Url::parse(&format!("{}{path}", url.trim_end_matches('/')))
        .map_err(|_| "invalid registry URL".to_owned())?;
    if endpoint.scheme() != "https" || endpoint.host_str().is_none() {
        return Err("registry URL must use HTTPS".into());
    }
    let resp = build_shared_http_client()
        .map_err(|e| format!("cannot construct registry HTTP client: {e}"))?
        .post(endpoint.clone())
        .timeout(Duration::from_secs(60))
        .bearer_auth(api_key)
        .json(request)
        .send()
        .await
        .map_err(net_error::context("registry profile request", &endpoint))?;
    let reply = publish_credentials::read_registry_json::<RegistryPublishProfileRoute>(
        "registry profile",
        resp,
        &endpoint,
        key_source,
        Some((url, api_key, app_id)),
    )
    .await?;
    Ok(reply.status)
}

/// Sign the profile and send it. Returns the registry's status (`stored`).
pub(super) fn send(
    statement: AppProfileStatement,
    target: &RegistryTarget,
    api_key: &str,
    key_source: &str,
    signer: &TarballSigner<'_>,
) -> Result<String, String> {
    let app_id = statement.app_id.clone();
    let request = sign(statement, signer)?;
    crate::block_on(
        "app profile",
        post(&target.url, api_key, key_source, &app_id, &request),
    )
}

/// `lastdb app publish --profile-only`: read the manifest, sign its profile and send it.
/// No release statement is built, so this needs no running node and no clean checkout.
/// The reply carries the registry's status of the profile (`stored`).
pub(super) fn publish_only(home: &Path, input: &PublishArgs) -> Result<AppPublishJson, String> {
    let profile = from_manifest_file(&input.manifest)?;
    let stored = if let Some((ci, source)) =
        publish_key::load_publish_key(input.publish_key.as_deref())?
    {
        let target = publish_key::ci_registry_target(input, &ci)?;
        publish_key::check_ci_key_scope(&profile.app_id, &ci)?;
        let signer = TarballSigner {
            publisher_key: &ci.publisher_key,
            signing_key: &ci.delegate_signing_key,
            delegation: Some(&ci.delegation),
        };
        send(profile, &target, ci.api_key.as_str(), source, &signer)?
    } else {
        let auth = RegistryAuth {
            env: input.env.as_deref(),
            api_key: input.api_key.as_deref(),
            registry_url: input.registry_url.as_deref(),
        };
        let target = publish_credentials::resolve_target(home, &auth)?;
        let key = publish_credentials::publisher_signing_key(home, input.key_file.as_deref())?;
        let publisher_key = BASE64.encode(key.verifying_key().as_bytes());
        let signer = TarballSigner {
            publisher_key: &publisher_key,
            signing_key: &key,
            delegation: None,
        };
        publish_credentials::with_registry_credential(home, &auth, &target, |api_key, source| {
            send(profile, &target, api_key, source, &signer)
        })?
    };
    Ok(AppPublishJson {
        status: stored,
        audience: None,
        index: None,
        private_list_path: None,
    })
}

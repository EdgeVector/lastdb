//! The local steps shared by `lastdb app publish` and `lastdb app publish --check`.

use super::interface_publish::build_publish_payload_steps;
use super::owner_app::record_published_location;
use super::publish_check::Steps;
use super::publish_credentials::{self, RegistryAuth, RegistryTarget};
use super::publish_key;
use super::publish_profile;
use super::publish_tarball;
use super::publish_tarball::PublishPayload;
use super::PublishArgs;
use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use lastdb_api::cli::app::AppPublishJson;
use lastdb_cloud_api::registry_profile::AppProfileStatement;
use std::path::Path;

/// Which key signs the listing.
pub(super) enum PlanKey {
    Root(SigningKey),
    Ci(publish_key::ParsedPublishKey, &'static str),
}

impl PlanKey {
    /// The publisher key the registry records for the app.
    pub(super) fn publisher_key(&self) -> String {
        match self {
            Self::Root(key) => BASE64.encode(key.verifying_key().as_bytes()),
            Self::Ci(ci, _) => ci.publisher_key.clone(),
        }
    }
}

/// Everything a publish needs before the first byte leaves the machine.
pub(super) struct PublishPlan<'a> {
    pub(super) input: &'a PublishArgs,
    /// The signed release statement and its publish request.
    pub(super) payload: PublishPayload,
    /// The exact canonical bytes the publisher signed.
    pub(super) statement: Vec<u8>,
    /// The unsigned app profile of the manifest.
    pub(super) profile: AppProfileStatement,
    pub(super) target: RegistryTarget,
    pub(super) key: PlanKey,
}

impl PublishPlan<'_> {
    pub(super) fn auth(&self) -> RegistryAuth<'_> {
        RegistryAuth {
            env: self.input.env.as_deref(),
            api_key: self.input.api_key.as_deref(),
            registry_url: self.input.registry_url.as_deref(),
        }
    }

    pub(super) fn tarball_signing_key(&self) -> &SigningKey {
        match &self.key {
            PlanKey::Root(key) => key,
            PlanKey::Ci(ci, _) => &ci.delegate_signing_key,
        }
    }
}

/// The store profile of the manifest: display name, category, tags and skills.
fn profile_step(input: &PublishArgs, steps: &mut Steps) -> Result<AppProfileStatement, String> {
    steps.step(
        "profile",
        publish_profile::from_manifest_file(&input.manifest),
        |profile| {
            format!(
                "{}: category {}, {} tag(s), {} skill(s)",
                profile.display_name,
                profile.category.as_deref().unwrap_or("none"),
                profile.tags.len(),
                profile.skills.len()
            )
        },
    )
}

/// Every local step of a publish: checkout, manifest, node versions, publisher key,
/// registry target, signature. Real publish and `--check` both run this.
pub(super) fn plan_publish<'a>(
    home: &Path,
    input: &'a PublishArgs,
    steps: &mut Steps,
) -> Result<PublishPlan<'a>, String> {
    let ci = publish_key::load_publish_key(input.publish_key.as_deref())?;
    if let Some((ci_key, source)) = ci {
        let target = steps.step(
            "registry_target",
            publish_key::ci_registry_target(input, &ci_key),
            |t| format!("{} ({}), CI key from {source}", t.url, t.target_env),
        )?;
        let mut statement =
            build_publish_payload_steps(None, input, Some(ci_key.env.as_str()), steps)?;
        let profile = profile_step(input, steps)?;
        steps.step(
            "publisher_key",
            publish_key::check_ci_key_scope(statement.app_id.as_str(), &ci_key),
            |_| {
                format!(
                    "delegated CI key for publisher {}, scope {}",
                    ci_key.publisher_key,
                    ci_key.delegation.app_id.as_deref().unwrap_or("all apps")
                )
            },
        )?;
        statement.publisher_delegation = Some(ci_key.delegation.clone());
        let (payload, statement) = steps.step(
            "signature",
            publish_tarball::sign_publish_payload(
                statement,
                &ci_key.publisher_key,
                &ci_key.delegate_signing_key,
            ),
            |(_, s)| format!("signed {} canonical bytes with the delegate key", s.len()),
        )?;
        return Ok(PublishPlan {
            input,
            payload,
            statement,
            profile,
            target,
            key: PlanKey::Ci(ci_key, source),
        });
    }
    let unsigned = build_publish_payload_steps(Some(home), input, None, steps)?;
    let profile = profile_step(input, steps)?;
    let auth = RegistryAuth {
        env: input.env.as_deref(),
        api_key: input.api_key.as_deref(),
        registry_url: input.registry_url.as_deref(),
    };
    let target = steps.step(
        "registry_target",
        publish_credentials::resolve_target(home, &auth),
        |t| format!("{} ({})", t.url, t.target_env),
    )?;
    let key = steps.step(
        "publisher_key",
        publish_credentials::publisher_signing_key(home, input.key_file.as_deref()),
        |key| {
            let from = input
                .key_file
                .as_ref()
                .map_or("the node's publisher key".to_owned(), |p| {
                    format!("key file {}", p.display())
                });
            format!("{from}: {}", BASE64.encode(key.verifying_key().as_bytes()))
        },
    )?;
    let pub_b64 = BASE64.encode(key.verifying_key().as_bytes());
    let (payload, statement) = steps.step(
        "signature",
        publish_tarball::sign_publish_payload(unsigned, &pub_b64, &key),
        |(_, s)| format!("signed {} canonical bytes", s.len()),
    )?;
    Ok(PublishPlan {
        input,
        payload,
        statement,
        profile,
        target,
        key: PlanKey::Root(key),
    })
}

/// The registry writes: upload the tarball, post the listing, record where it lives, then
/// store the app profile.
pub(super) fn send_plan(
    plan: &PublishPlan<'_>,
    api_key: &str,
    key_source: &str,
    signer: &publish_tarball::TarballSigner<'_>,
) -> Result<(AppPublishJson, Option<String>), String> {
    let send_profile = || {
        publish_profile::send(
            plan.profile.clone(),
            &plan.target,
            api_key,
            key_source,
            signer,
        )
    };
    publish_tarball::upload_source_tarball(
        &plan.input.manifest,
        &plan.target,
        api_key,
        key_source,
        &plan.payload,
        signer,
    )?;
    let resp = crate::block_on(
        "app publish",
        publish_credentials::post_publish(
            &plan.target.url,
            api_key,
            key_source,
            &plan.payload.app_id,
            &plan.payload.request,
        ),
    )?;
    let mut out = AppPublishJson {
        status: resp.status,
        audience: None,
        index: None,
        private_list_path: None,
    };
    // The store shows public apps only, so a private app sends no profile.
    let private = matches!(
        plan.payload
            .audience
            .as_deref()
            .map(lastdb_cloud_api::registry_tarball::TarballAudience::try_from),
        Some(Ok(lastdb_cloud_api::registry_tarball::TarballAudience::Private))
    );
    let note = if out.status == "listed" {
        // The release is listed. A profile the registry does not take is reported, not fatal.
        // The reply is unchanged: deployed readers decode it with a closed schema.
        match (!private).then(send_profile) {
            None => {}
            Some(Ok(status)) => eprintln!("note: app profile {status}"),
            Some(Err(error)) => eprintln!(
                "note: the app profile was not stored ({error}); send it again with \
                 `lastdb app publish --profile-only`"
            ),
        }
        record_published_location(&plan.target, api_key, key_source, &plan.payload, &mut out)?
    } else {
        None
    };
    Ok((out, note))
}

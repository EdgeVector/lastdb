//! The local steps shared by `lastdb app publish` and `lastdb app publish --check`.

use super::interface_publish::build_publish_payload_steps;
use super::owner_app::record_published_location;
use super::publish_check::Steps;
use super::publish_credentials::{self, RegistryAuth, RegistryTarget};
use super::publish_key;
use super::publish_tarball;
use super::publish_tarball::PublishPayload;
use super::PublishArgs;
use app_identity_crypto::SigningKey;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use lastdb_api::cli::app::AppPublishJson;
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
        steps.step(
            "publisher_key",
            publish_key::check_ci_key_scope(&statement, &ci_key),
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
            target,
            key: PlanKey::Ci(ci_key, source),
        });
    }
    let unsigned = build_publish_payload_steps(Some(home), input, None, steps)?;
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
        target,
        key: PlanKey::Root(key),
    })
}

/// The registry writes: upload the tarball, post the listing, record where it lives.
pub(super) fn send_plan(
    plan: &PublishPlan<'_>,
    api_key: &str,
    key_source: &str,
    signer: &publish_tarball::TarballSigner<'_>,
) -> Result<(AppPublishJson, Option<String>), String> {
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
    let note = if out.status == "listed" {
        record_published_location(&plan.target, api_key, key_source, &plan.payload, &mut out)?
    } else {
        None
    };
    Ok((out, note))
}

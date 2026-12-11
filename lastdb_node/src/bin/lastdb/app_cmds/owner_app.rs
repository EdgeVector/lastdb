//! Owner registry inspection (`lastdb app show`) and post-publish private list persistence.

use super::publish_credentials::{self, RegistryAuth, RegistryTarget};
use super::{print_pretty_json, OwnerAppArgs};
use crate::app_registry_index as registry;
use lastdb_cloud_api::registry::{
    OwnerAppInterface, OwnerAppResponse, OwnerAppTarball, PublishAppRequest, PublishAppResponse,
    SignedAppKeyRotation, SignedAppRevocation,
};
use lastdb_node::profile::endpoints::{
    environment_for_registry_api_url, registry_index_url_for, Environment,
};
use serde::Serialize;
use std::path::Path;

/// What `lastdb app publish` prints: the registry reply and where the listing lives.
#[derive(Debug, Serialize)]
pub(super) struct PublishOutput {
    pub(super) status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) audience: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) index: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) private_list_path: Option<String>,
}

impl From<PublishAppResponse> for PublishOutput {
    fn from(reply: PublishAppResponse) -> Self {
        Self {
            status: reply.status,
            audience: None,
            index: None,
            private_list_path: None,
        }
    }
}

pub(super) fn record_published_location(
    target: &RegistryTarget,
    api_key: &str,
    key_source: &str,
    payload: &PublishAppRequest,
    out: &mut PublishOutput,
) -> Result<Option<String>, String> {
    let audience = payload.audience.as_deref().unwrap_or("public");
    out.audience = Some(audience.to_owned());
    let reg_env = environment_for_registry_api_url(&target.url);
    if audience != "private" {
        if let Some(env) = reg_env {
            out.index = Some(registry_index_url_for(env).to_owned());
        }
        return Ok(None);
    }
    let app_id = payload.app_id.as_str();
    let owned = crate::block_on(
        "app owner read",
        publish_credentials::get_owned_app(&target.url, api_key, key_source, app_id),
    )?;
    let meta = &owned.metadata;
    let account = meta.account.as_str();
    let prefix = meta
        .private_prefix
        .as_deref()
        .filter(|p| registry::private_lists::valid_private_prefix(p))
        .ok_or("registry owner metadata missing valid 32-hex private_prefix")?;
    if let Some(env) = reg_env {
        let locator = registry::private_lists::save_for_app(env, account, Some(app_id), prefix)?;
        out.index = Some(locator.clone());
        return Ok(Some(format!(
            "Saved private list locator {locator} (run 'lastdb app show {app_id}' to view the private list URL)"
        )));
    }
    let path = format!("/v1/lists/private/{prefix}");
    out.private_list_path = Some(path.clone());
    Ok(Some(format!("Listed privately under {path}")))
}

/// What `lastdb app show --json` prints. Fields are declared in sorted order so the output
/// keeps the key order it had when it was built as a JSON object.
#[derive(Debug, Serialize)]
struct AppShowOutput {
    account: String,
    app_id: String,
    audience: String,
    environment: &'static str,
    index: Option<String>,
    interfaces: Vec<OwnerAppInterface>,
    key_rotations: Vec<SignedAppKeyRotation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    list_url: Option<String>,
    publisher_key: String,
    revocations: Vec<SignedAppRevocation>,
    saved: bool,
    source: String,
    status: String,
    tarballs: Vec<OwnerAppTarball>,
}

pub(super) fn show_owned_app(home: &Path, args: &OwnerAppArgs) -> Result<(), String> {
    if !registry::valid_app_id(&args.app_id) {
        return Err("invalid app_id".into());
    }
    let auth = RegistryAuth {
        env: args.env.as_deref(),
        api_key: args.api_key.as_deref(),
        registry_url: args.registry_url.as_deref(),
    };
    let target = publish_credentials::resolve_target(home, &auth)?;
    let owned = publish_credentials::with_registry_credential(
        home,
        &auth,
        &target,
        |api_key, key_source| {
            crate::block_on(
                "app show",
                publish_credentials::get_owned_app(&target.url, api_key, key_source, &args.app_id),
            )
        },
    )?;
    let reg_env = environment_for_registry_api_url(&target.url);
    let summary = build_summary(&args.app_id, target.target_env, reg_env, owned, args.save)?;
    if args.json {
        print_pretty_json(&summary);
    } else {
        print_human_summary(&summary);
    }
    Ok(())
}

fn build_summary(
    app_id: &str,
    target_env: Environment,
    reg_env: Option<Environment>,
    owned: OwnerAppResponse,
    save_only: bool,
) -> Result<AppShowOutput, String> {
    let meta = owned.metadata;
    let audience = meta.audience.unwrap_or_else(|| "public".to_owned());
    let mut index: Option<String> = None;
    let mut list_url: Option<String> = None;
    let mut saved = false;
    if audience == "private" {
        let prefix = meta
            .private_prefix
            .as_deref()
            .filter(|p| registry::private_lists::valid_private_prefix(p))
            .ok_or("registry owner metadata missing valid 32-hex private_prefix")?;
        if let Some(env) = reg_env {
            index = Some(registry::private_lists::save_for_app(
                env,
                &meta.account,
                Some(app_id),
                prefix,
            )?);
            saved = true;
            if !save_only {
                list_url = Some(registry::private_lists::private_index_url(env, prefix));
            }
        } else if !save_only {
            list_url = Some(format!("/v1/lists/private/{prefix}"));
        }
    } else if let Some(env) = reg_env {
        let public = registry_index_url_for(env).to_owned();
        index = Some(public.clone());
        if !save_only {
            list_url = Some(public);
        }
    }
    let mut interfaces = owned.interfaces;
    interfaces.sort_by(|a, b| {
        a.channel
            .cmp(&b.channel)
            .then_with(|| a.api_version.cmp(&b.api_version))
    });
    Ok(AppShowOutput {
        account: meta.account,
        app_id: app_id.to_owned(),
        audience,
        environment: reg_env.unwrap_or(target_env).as_str(),
        index,
        interfaces,
        key_rotations: owned.key_rotations,
        list_url,
        publisher_key: meta.publisher_key,
        revocations: owned.revocations,
        saved,
        source: meta.source.unwrap_or_default(),
        status: meta.status,
        tarballs: owned.tarballs,
    })
}

fn print_human_summary(summary: &AppShowOutput) {
    println!("App:           {}", summary.app_id);
    println!("Environment:   {}", summary.environment);
    println!("Status:        {}", summary.status);
    println!("Audience:      {}", summary.audience);
    println!("Account:       {}", summary.account);
    if let Some(idx) = &summary.index {
        let suffix = if summary.saved { " (saved)" } else { "" };
        println!("Index:         {idx}{suffix}");
    }
    if let Some(url) = &summary.list_url {
        println!("List URL:      {url}");
    }
    println!("Publisher key: {}", summary.publisher_key);
    if !summary.source.is_empty() {
        println!("Source:        {}", summary.source);
    }
    if !summary.interfaces.is_empty() {
        println!("Interfaces:");
        for r in &summary.interfaces {
            println!(
                "  {}\tapp API {}\t{}\t{}\t{}\t{}",
                r.channel, r.api_version, r.app_version, r.sha, r.status, r.published_at,
            );
        }
    }
    print_owner_supply_chain(summary);
}

fn print_owner_supply_chain(summary: &AppShowOutput) {
    println!("Tarballs:      {}", summary.tarballs.len());
    for row in &summary.tarballs {
        println!(
            "  {}\t{}\t{} bytes\t{}",
            row.sha, row.tarball_sha256, row.size, row.uploaded_at,
        );
    }
    println!("Key rotations: {}", summary.key_rotations.len());
    for row in &summary.key_rotations {
        println!(
            "  {} -> {}\t{}",
            row.old_publisher_key, row.new_publisher_key, row.rotated_at,
        );
    }
    println!("Revocations:   {}", summary.revocations.len());
    for row in &summary.revocations {
        let stmt = &row.statement;
        println!(
            "  {}\tapp API {}\t{}={}\t{}",
            stmt.channel,
            stmt.api_version,
            stmt.target.target_type.as_str(),
            stmt.target.value,
            stmt.revoked_at,
        );
    }
}

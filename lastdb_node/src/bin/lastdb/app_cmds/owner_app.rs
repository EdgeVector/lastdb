//! Owner registry inspection (`lastdb app show`) and post-publish private list persistence.

use super::publish_credentials::{self, RegistryAuth, RegistryTarget};
use super::{print_pretty_json, OwnerAppArgs};
use crate::app_registry_index as registry;
use lastdb_cloud_api::registry::{PublishAppRequest, PublishAppResponse};
use lastdb_node::profile::endpoints::{
    environment_for_registry_api_url, registry_index_url_for, Environment,
};
use serde::Serialize;
use serde_json::{json, Value};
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
    let (owned, _) = crate::block_on(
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
        let locator = registry::private_lists::save_for_app(env, account, app_id, prefix)?;
        out.index = Some(locator.clone());
        return Ok(Some(format!(
            "Saved private list locator {locator} (run 'lastdb app show {app_id}' to view the private list URL)"
        )));
    }
    let path = format!("/v1/lists/private/{prefix}");
    out.private_list_path = Some(path.clone());
    Ok(Some(format!("Listed privately under {path}")))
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
    let (owned, raw) = publish_credentials::with_registry_credential(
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
    let summary = build_summary(
        &args.app_id,
        target.target_env,
        reg_env,
        &owned,
        &raw,
        args.save,
    )?;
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
    owned: &lastdb_cloud_api::registry::OwnerAppResponse,
    raw: &Value,
    save_only: bool,
) -> Result<Value, String> {
    let meta = &owned.metadata;
    let audience = meta.audience.as_deref().unwrap_or("public");
    let status = meta.status.as_str();
    let account = meta.account.as_str();
    let publisher_key = meta.publisher_key.as_str();
    let source = meta.source.as_deref().unwrap_or("");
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
                env, account, app_id, prefix,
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
    let interfaces = clean_interfaces(&owned.interfaces);
    let tarballs = raw_array(raw, "tarballs");
    let key_rotations = raw_array(raw, "key_rotations");
    let revocations = raw_array(raw, "revocations");
    let mut out = json!({
        "app_id": app_id,
        "environment": reg_env.unwrap_or(target_env).as_str(),
        "status": status,
        "audience": audience,
        "account": account,
        "publisher_key": publisher_key,
        "source": source,
        "index": index,
        "saved": saved,
        "interfaces": interfaces,
        "tarballs": tarballs,
        "key_rotations": key_rotations,
        "revocations": revocations,
    });
    if let (Some(url), Some(obj)) = (list_url, out.as_object_mut()) {
        obj.insert("list_url".into(), json!(url));
    }
    Ok(out)
}

fn clean_interfaces(rows: &[lastdb_cloud_api::registry::OwnerAppInterface]) -> Vec<Value> {
    let mut sorted = rows.to_vec();
    sorted.sort_by(|a, b| {
        a.channel
            .cmp(&b.channel)
            .then_with(|| a.api_version.cmp(&b.api_version))
    });
    sorted
        .into_iter()
        .map(|row| {
            json!({
                "channel": row.channel,
                "api_version": row.api_version,
                "app_version": row.app_version,
                "sha": row.sha,
                "status": row.status,
                "published_at": row.published_at,
            })
        })
        .collect()
}

fn print_human_summary(summary: &Value) {
    let s = |k: &str| summary.get(k).and_then(Value::as_str).unwrap_or("");
    println!("App:           {}", s("app_id"));
    println!("Environment:   {}", s("environment"));
    println!("Status:        {}", s("status"));
    println!("Audience:      {}", s("audience"));
    println!("Account:       {}", s("account"));
    if let Some(idx) = summary.get("index").and_then(Value::as_str) {
        let suffix = if summary["saved"].as_bool() == Some(true) {
            " (saved)"
        } else {
            ""
        };
        println!("Index:         {idx}{suffix}");
    }
    if let Some(url) = summary.get("list_url").and_then(Value::as_str) {
        println!("List URL:      {url}");
    }
    println!("Publisher key: {}", s("publisher_key"));
    if !s("source").is_empty() {
        println!("Source:        {}", s("source"));
    }
    if let Some(rows) = summary
        .get("interfaces")
        .and_then(Value::as_array)
        .filter(|r| !r.is_empty())
    {
        println!("Interfaces:");
        for r in rows {
            println!(
                "  {}\tapp API {}\t{}\t{}\t{}\t{}",
                r["channel"].as_str().unwrap_or(""),
                r["api_version"].as_u64().unwrap_or(0),
                r["app_version"].as_str().unwrap_or(""),
                r["sha"].as_str().unwrap_or(""),
                r["status"].as_str().unwrap_or(""),
                r["published_at"].as_str().unwrap_or(""),
            );
        }
    }
    print_owner_supply_chain(summary);
}

fn raw_array(raw: &Value, key: &str) -> Vec<Value> {
    raw.get(key)
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn print_owner_supply_chain(summary: &Value) {
    let tarballs = raw_array(summary, "tarballs");
    println!("Tarballs:      {}", tarballs.len());
    for row in &tarballs {
        println!(
            "  {}\t{}\t{} bytes\t{}",
            row["sha"].as_str().unwrap_or(""),
            row["tarball_sha256"].as_str().unwrap_or(""),
            row["size"].as_u64().unwrap_or(0),
            row["uploaded_at"].as_str().unwrap_or(""),
        );
    }
    let rotations = raw_array(summary, "key_rotations");
    println!("Key rotations: {}", rotations.len());
    for row in &rotations {
        println!(
            "  {} -> {}\t{}",
            row["old_publisher_key"].as_str().unwrap_or(""),
            row["new_publisher_key"].as_str().unwrap_or(""),
            row["rotated_at"].as_str().unwrap_or(""),
        );
    }
    let revocations = raw_array(summary, "revocations");
    println!("Revocations:   {}", revocations.len());
    for row in &revocations {
        let stmt = &row["statement"];
        let target = &stmt["target"];
        println!(
            "  {}\tapp API {}\t{}={}\t{}",
            stmt["channel"].as_str().unwrap_or(""),
            stmt["api_version"].as_u64().unwrap_or(0),
            target["type"].as_str().unwrap_or(""),
            target["value"].as_str().unwrap_or(""),
            stmt["revoked_at"].as_str().unwrap_or(""),
        );
    }
}

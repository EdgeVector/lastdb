//! Publish the clean checkout and the running node's exact app interface.

use super::publish_check::Steps;
use super::publish_credentials;
use super::publish_plan::{plan_publish, send_plan, PlanKey};
use super::publish_tarball;
use super::*;
use crate::app_registry_index as registry;
use fold_db::schema::types::DeclarativeSchemaDefinition;
use lastdb_node::exec::normalize_app_manifest_schema;
use schema_types::expand_manifest_schema;
use serde_json::{json, Value};
use std::process::Command;
use std::time::Duration;

/// One schema of the manifest, with the ids the node computes when it stores it.
pub(super) struct ListedSchema {
    pub(super) name: String,
    descriptive_name: Option<String>,
    identity: Option<String>,
    definition_id: String,
}

pub(super) fn listed_schemas(manifest: &Value, app_id: &str) -> Result<Vec<ListedSchema>, String> {
    let schemas = manifest
        .get("schemas")
        .ok_or("manifest must list the schemas the app declares in `schemas` (an empty list when it declares none)")?
        .as_array()
        .ok_or("manifest `schemas` must be a list of schema declarations")?;
    let untyped: Vec<String> = schemas
        .iter()
        .flat_map(|s| {
            let name = s["name"].as_str().unwrap_or("?");
            let typed = s["field_types"].as_object();
            s["fields"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(move |v| {
                    let f = v.as_str()?;
                    (!typed.is_some_and(|m| m.contains_key(f))).then(|| format!("{name}.{f}"))
                })
        })
        .collect();
    if !untyped.is_empty() {
        return Err(format!(
            "every schema field needs a type in field_types; these fields have none: {}",
            untyped.join(", ")
        ));
    }
    schemas
        .iter()
        .map(|entry| {
            let label = entry["name"].as_str().unwrap_or("<unnamed>");
            let mut entry = entry.clone();
            if let Some(obj) = entry.as_object_mut() {
                obj.remove("retention");
            }
            expand_manifest_schema(&mut entry)?;
            let raw: DeclarativeSchemaDefinition = serde_json::from_value(entry).map_err(|e| {
                format!("manifest schema '{label}' is not a schema declaration: {e}")
            })?;
            let s = normalize_app_manifest_schema(app_id, raw)
                .map_err(|e| format!("manifest schema '{label}' cannot be declared: {e}"))?;
            if s.identity_hash.is_none() {
                return Err(format!("manifest schema '{label}' has no identity hash"));
            }
            let definition_id = registry::portable_definition_id(&s)
                .map_err(|e| format!("manifest schema '{label}' has no definition id: {e}"))?;
            Ok(ListedSchema {
                name: s.name.clone(),
                descriptive_name: s.descriptive_name.clone(),
                identity: s.identity_hash.clone(),
                definition_id,
            })
        })
        .collect()
}

/// Compare the manifest with what the running node holds for the app. The
/// manifest decides the listing, so a held schema whose identity differs is a
/// note: installing the new version updates it. A held schema that the
/// manifest does not list in any form is an error.
fn held_schema_notes(
    socket: &Path,
    app_id: &str,
    listed: &[ListedSchema],
) -> Result<Vec<String>, String> {
    let held = get_path_retry(socket, "/api/schemas", Duration::from_secs(30))
        .and_then(|raw| parse_json_response(&raw, "GET /api/schemas"))
        .and_then(|v| {
            let rows = v.get("data").unwrap_or(&v)["schemas"]
                .as_array()
                .ok_or_else(|| "the node's schema list has no schemas array".to_string())?;
            let text = |r: &Value, k: &str| r[k].as_str().map(str::to_string);
            Ok(rows
                .iter()
                .filter(|r| r["owner_app_id"].as_str() == Some(app_id))
                .map(|r| {
                    (
                        text(r, "name").unwrap_or_default(),
                        text(r, "descriptive_name"),
                        text(r, "identity_hash"),
                    )
                })
                .collect::<Vec<_>>())
        })
        .map_err(|e| {
            format!(
                "publish reads the running node at {} to compare it with the manifest of app '{app_id}': {e}",
                socket.display()
            )
        })?;
    let (mut notes, mut unlisted) = (Vec::new(), Vec::new());
    for (h_name, h_desc, h_id) in &held {
        let hid = h_id.as_deref();
        let rel: Vec<_> = listed
            .iter()
            .filter(|l| {
                l.name == *h_name
                    || (hid.is_some() && l.identity.as_deref() == hid)
                    || (h_desc.is_some() && l.descriptive_name == *h_desc)
            })
            .collect();
        if rel
            .iter()
            .any(|l| hid.is_some() && l.identity.as_deref() == hid)
        {
            continue;
        }
        match rel.first() {
            Some(l) => notes.push(format!(
                "{}: the node holds an older definition; installing this version will update it",
                l.name
            )),
            None => unlisted.push(format!(
                "{h_name} (identity {}) is not listed",
                hid.unwrap_or("none")
            )),
        }
    }
    unlisted.is_empty().then_some(notes).ok_or_else(|| {
        format!(
            "the manifest must list every schema app '{app_id}' declares, exactly as declared; the running node holds: {}",
            unlisted.join("; ")
        )
    })
}

#[path = "publish_access.rs"]
mod publish_access;
pub(super) use publish_access::declared_access;

pub(super) fn git(root: &Path, args: &[&str]) -> Result<String, String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .output()
        .map_err(|e| e.to_string())?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .ok_or_else(|| format!("git {} failed", args.join(" ")))
}

pub(super) fn publish_payload(home: &Path, input: &PublishArgs) -> Result<Value, String> {
    build_publish_payload(Some(home), input, None)
}

type Manifest = (Value, String, String, Vec<ListedSchema>);

fn read_checkout(input: &PublishArgs) -> Result<(PathBuf, PathBuf), String> {
    let path = input.manifest.canonicalize().map_err(|e| e.to_string())?;
    let root = PathBuf::from(
        git(
            path.parent().ok_or("manifest parent is missing")?,
            &["rev-parse", "--show-toplevel"],
        )
        .map_err(|_| {
            "this app checkout is not a Git repository: run `git init`, commit the app, \
             and add an HTTPS GitHub `origin` ending in .git before publishing"
                .to_owned()
        })?,
    );
    let checkout_root = root.canonicalize().map_err(|e| e.to_string())?;
    if checkout_root.join("lastdb-app.json") != path {
        return Err("use lastdb-app.json at the Git root".to_owned());
    }
    if !git(&root, &["status", "--porcelain"])?.is_empty() {
        return Err("publish requires a clean git checkout".to_owned());
    }
    Ok((path, root))
}

fn read_manifest(path: &Path) -> Result<Manifest, String> {
    let m: Value = serde_json::from_slice(&std::fs::read(path).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    let app_id = m["app_id"]
        .as_str()
        .ok_or("manifest requires app_id")?
        .to_owned();
    if !registry::valid_app_id(&app_id) {
        return Err("invalid app_id".to_owned());
    }
    let listed = listed_schemas(&m, &app_id)?;
    let ver = m["version"]
        .as_str()
        .ok_or("manifest requires version")?
        .to_owned();
    if ver.trim() != ver || ver.is_empty() {
        return Err(
            "version must be a non-empty SemVer string without surrounding whitespace".to_owned(),
        );
    }
    semver::Version::parse(&ver).map_err(|e| format!("version must be valid SemVer: {e}"))?;
    Ok((m, app_id, ver, listed))
}

fn read_origin(root: &Path) -> Result<(String, String), String> {
    let source = git(root, &["remote", "get-url", "origin"])?;
    if !registry::valid_source(&source) {
        return Err("origin must be an https://github.com/owner/repo.git URL (a public or private repository)".to_owned());
    }
    let sha = git(root, &["rev-parse", "HEAD"])?;
    Ok((source, sha))
}

pub(super) fn build_publish_payload(
    home: Option<&Path>,
    input: &PublishArgs,
    env_hint: Option<&str>,
) -> Result<Value, String> {
    build_publish_payload_steps(home, input, env_hint, &mut Steps::default())
}

/// Build the unsigned listing. Each stage is recorded in `steps`, so
/// `lastdb app publish --check` can report it. A real publish ignores the record.
pub(super) fn build_publish_payload_steps(
    home: Option<&Path>,
    input: &PublishArgs,
    env_hint: Option<&str>,
    steps: &mut Steps,
) -> Result<Value, String> {
    let (path, root) = steps.step("git_worktree", read_checkout(input), |(_, root)| {
        format!("clean checkout at {}", root.display())
    })?;
    let (m, app_id, ver, listed) = steps.step("manifest", read_manifest(&path), |m| {
        format!("{} {}, {} schema(s) declared", m.1, m.2, m.3.len())
    })?;
    let (source, sha) = steps.step("source_and_sha", read_origin(&root), |(source, sha)| {
        format!("source {source}, sha {sha}")
    })?;
    let (build, api_version, outbox) = steps.step(
        "node_versions",
        resolve_publish_versions(home, &app_id, &listed),
        |(build, api_version, outbox)| {
            let from = if home.is_some() {
                "running node"
            } else {
                "this lastdb build"
            };
            format!(
                "{from}: build {build}, api_version {api_version}, outbox_format_version {outbox}"
            )
        },
    )?;
    let channel = input
        .channel
        .as_deref()
        .unwrap_or(registry::DEFAULT_CHANNEL);
    let payload = steps.step(
        "listing",
        (|| {
            registry::validate_channel(channel)?;
            let decl = m.get("access").ok_or("manifest requires access")?;
            let mut payload = json!({
                "app_id": app_id, "app_version": ver, "source": source, "sha": sha,
                "channel": channel, "api_version": api_version, "lastdb_build": build,
                "access": declared_access(&listed, decl)?
            });
            if m.get("outbox_format_version").is_some() {
                payload["outbox_format_version"] = json!(outbox);
            }
            if let Some(aud) = m.get("audience") {
                if !aud
                    .as_str()
                    .is_some_and(|v| v == "public" || v == "private")
                {
                    return Err("manifest audience must be public or private".to_owned());
                }
                payload["audience"] = aud.clone();
            }
            payload["dependencies"] =
                json!(super::publish_links::manifest_dependencies(&m, &app_id)?);
            super::publish_links::copy_relationships(&m, &app_id, &mut payload)?;
            if let Some(d) = m
                .get("description")
                .or_else(|| m.pointer("/metadata/description"))
                .filter(|v| !v.is_null())
            {
                let text = d.as_str().ok_or("manifest description must be a string")?;
                payload["description"] = json!(text);
            }
            Ok(payload)
        })(),
        |_| format!("channel {channel}, access, audience, dependencies"),
    )?;
    if !input.dry_run && !input.check {
        let env = input.env.as_deref().or(env_hint).unwrap_or("prod");
        super::advisor::print_publish_notes(&input.manifest, env, channel)?;
    }
    Ok(payload)
}

fn resolve_publish_versions(
    home: Option<&Path>,
    app_id: &str,
    listed: &[ListedSchema],
) -> Result<(String, u32, u32), String> {
    let Some(home) = home else {
        return Ok((
            lastdb_node::version::build_version().to_owned(),
            lastdb_node::version::APP_API_VERSION,
            lastdb_node::version::CURRENT_OUTBOX_FORMAT_VERSION,
        ));
    };
    let (build, _, api_version, outbox, _) = registry::running_node(home)?;
    let sock = lastdb_node::lastdb_uds::socket_path(home);
    for note in held_schema_notes(&sock, app_id, listed)? {
        eprintln!("{note}");
    }
    Ok((build, api_version, outbox))
}

pub(super) fn publish_interface(home: &Path, input: &PublishArgs) -> Result<(), String> {
    if let Some(path) = &input.prepare {
        let payload = publish_payload(home, input)?;
        let pretty = serde_json::to_vec_pretty(&payload).unwrap_or_default();
        crate::write_new_private_file(path, &pretty, "prepared app declaration")?;
        println!("Validated unsigned app declaration; nothing published");
        return Ok(());
    }
    let plan = plan_publish(home, input, &mut Steps::default())?;
    let (response, private_note) = match &plan.key {
        PlanKey::Ci(ci, source) => {
            let signer = publish_tarball::TarballSigner {
                publisher_key: &ci.publisher_key,
                signing_key: &ci.delegate_signing_key,
                delegation: Some(&ci.delegation),
            };
            send_plan(&plan, ci.api_key.as_str(), source, &signer)?
        }
        PlanKey::Root(key) => {
            let publisher_key = plan.key.publisher_key();
            let signer = publish_tarball::TarballSigner {
                publisher_key: &publisher_key,
                signing_key: key,
                delegation: None,
            };
            publish_credentials::with_registry_credential(
                home,
                &plan.auth(),
                &plan.target,
                |api_key, source| send_plan(&plan, api_key, source, &signer),
            )?
        }
    };
    print_pretty_json(&response);
    if !input.json {
        if let Some(line) = private_note {
            println!("{line}");
        }
    }
    (response["status"].as_str() == Some("listed"))
        .then_some(())
        .ok_or_else(|| "registry did not list the app".into())
}

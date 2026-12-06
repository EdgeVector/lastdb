//! Publish the clean checkout and the running node's exact app interface.

use super::owner_app::record_published_location;
use super::publish_credentials::{self, RegistryAuth};
use super::publish_key;
use super::*;
use crate::app_registry_index as registry;
use app_identity_crypto::{canonicalize, sign, sign_tarball, PublisherDelegation, SigningKey};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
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

enum ManifestSide {
    All,
    Names(Vec<String>),
}

/// Turn the manifest's access block into the listing's: each schema name gains
/// the definition ID of the manifest's own declaration of it, the id the node
/// reports once it stores that schema. `"*"` is allowed at every app API
/// version and stays `"*"`.
pub(super) fn declared_access(listed: &[ListedSchema], decl: &Value) -> Result<Value, String> {
    let read = manifest_side(decl, "read")?;
    let write = manifest_side(decl, "write")?;
    let extensions = manifest_list(decl, "extensions")?;
    let access = json!({
        "read": side_value(&read, listed)?,
        "write": side_value(&write, listed)?,
        "extensions": extensions,
    });
    let parsed: app_identity_crypto::Access =
        serde_json::from_value(access.clone()).map_err(|e| format!("manifest `access`: {e}"))?;
    app_identity_crypto::access_well_formed(&parsed)
        .then_some(access)
        .ok_or_else(|| "manifest `access` has an invalid schema name or extension name".into())
}

fn manifest_side(decl: &Value, key: &str) -> Result<ManifestSide, String> {
    let Some(value) = decl.get(key) else {
        return Err(format!(
            "manifest `access.{key}` must be a list of schema names or \"*\""
        ));
    };
    if value.as_str() == Some(app_identity_crypto::ALL_SCHEMAS) {
        return Ok(ManifestSide::All);
    }
    let Some(items) = value.as_array() else {
        return Err(format!(
            "manifest `access.{key}` must be a list of schema names or \"*\""
        ));
    };
    let names = items
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .ok_or_else(|| format!("manifest `access.{key}` entries must be strings"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ManifestSide::Names(names))
}

fn manifest_list(decl: &Value, key: &str) -> Result<Vec<String>, String> {
    decl.get(key)
        .and_then(Value::as_array)
        .ok_or_else(|| format!("manifest `access.{key}` must be a list"))?
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .ok_or_else(|| format!("manifest `access.{key}` entries must be strings"))
        })
        .collect()
}

fn side_value(side: &ManifestSide, listed: &[ListedSchema]) -> Result<Value, String> {
    let ManifestSide::Names(names) = side else {
        return Ok(json!(app_identity_crypto::ALL_SCHEMAS));
    };
    names
        .iter()
        .map(|name| {
            listed
                .iter()
                .find(|l| l.name == *name)
                .map(|l| (name.clone(), json!(l.definition_id)))
                .ok_or_else(|| {
                    format!("access names schema '{name}', but the manifest does not declare it")
                })
        })
        .collect::<Result<serde_json::Map<String, Value>, String>>()
        .map(Value::Object)
}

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

pub(super) fn build_publish_payload(
    home: Option<&Path>,
    input: &PublishArgs,
    env_hint: Option<&str>,
) -> Result<Value, String> {
    let path = input.manifest.canonicalize().map_err(|e| e.to_string())?;
    let root = PathBuf::from(git(
        path.parent().ok_or("manifest parent is missing")?,
        &["rev-parse", "--show-toplevel"],
    )?);
    if !git(&root, &["status", "--porcelain"])?.is_empty() {
        return Err("publish requires a clean git checkout".into());
    }
    let m: Value = serde_json::from_slice(&std::fs::read(&path).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    let app_id = m["app_id"].as_str().ok_or("manifest requires app_id")?;
    if !registry::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let listed = listed_schemas(&m, app_id)?;
    let ver = m["version"].as_str().ok_or("manifest requires version")?;
    if ver.trim() != ver || ver.is_empty() {
        return Err(
            "version must be a non-empty SemVer string without surrounding whitespace".into(),
        );
    }
    semver::Version::parse(ver).map_err(|e| format!("version must be valid SemVer: {e}"))?;
    let source = git(&root, &["remote", "get-url", "origin"])?;
    if !registry::valid_source(&source) {
        return Err("origin must be a public https://github.com/owner/repo.git URL".into());
    }
    let sha = git(&root, &["rev-parse", "HEAD"])?;
    let (build, api_version, outbox) = resolve_publish_versions(home, app_id, &listed)?;
    let channel = input
        .channel
        .as_deref()
        .unwrap_or(registry::DEFAULT_CHANNEL);
    registry::validate_channel(channel)?;
    let mut payload = json!({
        "app_id": app_id, "app_version": ver, "source": source, "sha": sha,
        "channel": channel, "api_version": api_version, "lastdb_build": build
    });
    if let Some(decl) = m.get("access") {
        payload["access"] = declared_access(&listed, decl)?;
    }
    if m.get("outbox_format_version").is_some() {
        payload["outbox_format_version"] = json!(outbox);
    }
    if let Some(aud) = m.get("audience") {
        if !aud
            .as_str()
            .is_some_and(|v| v == "public" || v == "private")
        {
            return Err("manifest audience must be public or private".into());
        }
        payload["audience"] = aud.clone();
    }
    payload["dependencies"] = json!(super::publish_links::manifest_dependencies(&m, app_id)?);
    super::publish_links::copy_relationships(&m, app_id, &mut payload)?;
    if let Some(d) = m
        .get("description")
        .or_else(|| m.pointer("/metadata/description"))
        .filter(|v| !v.is_null())
    {
        let text = d.as_str().ok_or("manifest description must be a string")?;
        payload["description"] = json!(text);
    }
    if !input.dry_run {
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

pub(super) struct TarballSigner<'a> {
    pub(super) publisher_key: &'a str,
    pub(super) signing_key: &'a SigningKey,
    pub(super) delegation: Option<&'a PublisherDelegation>,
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
    if out.stdout.len() > exemem_cloud_api::registry::MAX_APP_TARBALL_BYTES {
        eprintln!(
            "note: source archive ({} bytes) exceeds 5 MiB registry mirror limit; skipping tarball upload",
            out.stdout.len()
        );
        return Ok(None);
    }
    let digest = fold_db::hex::sha256_hex(&out.stdout);
    Ok(Some((out.stdout, digest)))
}

pub(super) fn upload_source_tarball(
    manifest: &Path,
    target: &publish_credentials::RegistryTarget,
    api_key: &str,
    key_source: &str,
    payload: &Value,
    signer: &TarballSigner<'_>,
) -> Result<(), String> {
    let app_id = payload["app_id"]
        .as_str()
        .ok_or("publish payload missing app_id")?;
    let sha = payload["sha"]
        .as_str()
        .ok_or("publish payload missing sha")?;
    let Some((bytes, tarball_sha256)) = create_source_tarball(manifest, sha)? else {
        return Ok(());
    };
    let size = bytes.len() as u64;
    let publisher_sig = sign_tarball(signer.signing_key, app_id, sha, &tarball_sha256, size)?;
    let req = exemem_cloud_api::registry::UploadTarballRequest {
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
        publish_credentials::post_tarball(&target.url, api_key, key_source, app_id, &req),
    )?;
    if matches!(
        outcome,
        publish_credentials::TarballUploadOutcome::Unsupported
    ) {
        eprintln!(
            "note: registry does not support source tarball upload yet (HTTP 404); proceeding with git-only listing"
        );
    }
    Ok(())
}

pub(super) fn publish_interface(home: &Path, input: &PublishArgs) -> Result<(), String> {
    if let Some(path) = &input.prepare {
        let payload = publish_payload(home, input)?;
        let pretty = serde_json::to_vec_pretty(&payload).unwrap_or_default();
        crate::write_new_private_file(path, &pretty, "prepared app declaration")?;
        println!("Validated unsigned app declaration; nothing published");
        return Ok(());
    }
    let (response, private_note) = if let Some((ci_key, source)) =
        publish_key::load_publish_key(input.publish_key.as_deref())?
    {
        publish_key::send_ci_publish(input, &ci_key, source)?
    } else {
        let mut payload = publish_payload(home, input)?;
        let auth = RegistryAuth {
            env: input.env.as_deref(),
            api_key: input.api_key.as_deref(),
            registry_url: input.registry_url.as_deref(),
        };
        let target = publish_credentials::resolve_target(home, &auth)?;
        let key = publish_credentials::publisher_signing_key(home, input.key_file.as_deref())?;
        let publisher_key = BASE64.encode(key.verifying_key().as_bytes());
        let mut stmt = payload
            .as_object()
            .ok_or("invalid publish payload")?
            .clone();
        stmt.remove("description");
        let sig = sign(
            &key,
            &canonicalize(&Value::Object(stmt)).map_err(|e| e.to_string())?,
        );
        payload["publisher_key"] = json!(publisher_key);
        payload["publisher_sig"] = json!(BASE64.encode(sig));
        let signer = TarballSigner {
            publisher_key: &publisher_key,
            signing_key: &key,
            delegation: None,
        };
        publish_credentials::with_registry_credential(home, &auth, &target, |api_key, source| {
            upload_source_tarball(&input.manifest, &target, api_key, source, &payload, &signer)?;
            let mut resp = crate::block_on(
                "app publish",
                publish_credentials::post_publish(&target.url, api_key, source, &payload),
            )?;
            let note = if resp["status"].as_str() == Some("listed") {
                record_published_location(&target, api_key, source, &payload, &mut resp)?
            } else {
                None
            };
            Ok((resp, note))
        })?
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

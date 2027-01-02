//! Publish the clean checkout and the running node's exact app interface.

use super::publish_check::Steps;
use super::publish_credentials;
use super::publish_plan::{plan_publish, send_plan, PlanKey};
use super::publish_tarball;
use super::*;
use crate::app_registry_index as registry;
use fold_db::schema::types::DeclarativeSchemaDefinition;
use lastdb_api::local::AppManifest;
use lastdb_cloud_api::registry::AppReleaseStatement;
use lastdb_node::exec::normalize_app_manifest_schema;
use std::process::Command;

/// One schema of the manifest, with the ids the node computes when it stores it.
pub(super) struct ListedSchema {
    pub(super) name: String,
    pub(super) descriptive_name: Option<String>,
    pub(super) identity: Option<String>,
    pub(super) definition_id: String,
}

pub(super) fn listed_schemas(manifest: &AppManifest) -> Result<Vec<ListedSchema>, String> {
    manifest
        .schemas
        .iter()
        .map(|schema| {
            let label = schema.name.as_str();
            let raw = schema_types::DeclarativeSchemaDefinition::from_declared(schema.clone())
                .map(DeclarativeSchemaDefinition::from)
                .map_err(|e| {
                    format!("manifest schema '{label}' is not a schema declaration: {e}")
                })?;
            let s = normalize_app_manifest_schema(&manifest.app_id, raw)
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

#[path = "publish_access.rs"]
mod publish_access;
pub(super) use publish_access::declared_access;
#[path = "publish_held_schemas.rs"]
mod publish_held_schemas;
use publish_held_schemas::held_schema_notes;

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

pub(super) fn publish_payload(
    home: &Path,
    input: &PublishArgs,
) -> Result<AppReleaseStatement, String> {
    build_publish_payload(Some(home), input, None)
}

type Manifest = (AppManifest, Vec<ListedSchema>);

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
    let m = registry::managed_manifest::parse_manifest(
        &std::fs::read(path).map_err(|e| e.to_string())?,
    )?;
    if !registry::valid_app_id(&m.app_id) {
        return Err("invalid app_id".to_owned());
    }
    let listed = listed_schemas(&m)?;
    let ver = &m.version;
    if ver.trim() != ver || ver.is_empty() {
        return Err(
            "version must be a non-empty SemVer string without surrounding whitespace".to_owned(),
        );
    }
    semver::Version::parse(ver).map_err(|e| format!("version must be valid SemVer: {e}"))?;
    Ok((m, listed))
}

fn read_origin(root: &Path) -> Result<(String, String), String> {
    let source = git(root, &["remote", "get-url", "origin"])?;
    if !registry::valid_source(&source) {
        return Err("origin must be an https://github.com/owner/repo.git URL (a public or private repository)".to_owned());
    }
    let sha = git(root, &["rev-parse", "HEAD"])?;
    Ok((source, sha))
}

enum PublishTarget<'a> {
    Compiled,
    RequireOwner(&'a Path),
    Preview {
        home: &'a Path,
        node: registry::RunningNode,
        checked: &'a mut bool,
    },
}

pub(super) fn preview_publish_payload(
    home: &Path,
    input: &PublishArgs,
) -> Result<(AppReleaseStatement, bool), String> {
    let node = registry::running_node(home)?;
    let mut checked = false;
    let target = if node.source == "socket" {
        PublishTarget::Preview {
            home,
            node,
            checked: &mut checked,
        }
    } else {
        PublishTarget::Compiled
    };
    let payload =
        build_publish_payload_with(target, input, input.env.as_deref(), &mut Steps::default())?;
    Ok((payload, checked))
}

pub(super) fn build_publish_payload(
    home: Option<&Path>,
    input: &PublishArgs,
    env_hint: Option<&str>,
) -> Result<AppReleaseStatement, String> {
    build_publish_payload_steps(home, input, env_hint, &mut Steps::default())
}

/// Build the unsigned listing. Each stage is recorded in `steps`, so
/// `lastdb app publish --check` can report it. A real publish ignores the record.
pub(super) fn build_publish_payload_steps(
    home: Option<&Path>,
    input: &PublishArgs,
    env_hint: Option<&str>,
    steps: &mut Steps,
) -> Result<AppReleaseStatement, String> {
    let target = match home {
        Some(home) => PublishTarget::RequireOwner(home),
        None => PublishTarget::Compiled,
    };
    build_publish_payload_with(target, input, env_hint, steps)
}

fn build_publish_payload_with(
    target: PublishTarget<'_>,
    input: &PublishArgs,
    env_hint: Option<&str>,
    steps: &mut Steps,
) -> Result<AppReleaseStatement, String> {
    let (path, root) = steps.step("git_worktree", read_checkout(input), |(_, root)| {
        format!("clean checkout at {}", root.display())
    })?;
    let (m, listed) = steps.step("manifest", read_manifest(&path), |(m, listed)| {
        format!(
            "{} {}, {} schema(s) declared",
            m.app_id,
            m.version,
            listed.len()
        )
    })?;
    let (source, sha) = steps.step("source_and_sha", read_origin(&root), |(source, sha)| {
        format!("source {source}, sha {sha}")
    })?;
    let from_node = !matches!(target, PublishTarget::Compiled);
    let (build, api_version) = steps.step(
        "node_versions",
        resolve_publish_versions(target, &m.app_id, &listed),
        |(build, api_version)| {
            let from = if from_node {
                "running node"
            } else {
                "this lastdb build"
            };
            format!("{from}: build {build}, app_api_version {api_version}")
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
            let (indexers, indexer) = super::publish_links::relationships(&m)?;
            let payload = AppReleaseStatement {
                kind: lastdb_cloud_api::registry::APP_RELEASE_KIND.to_owned(),
                app_id: m.app_id.clone(),
                app_version: m.version.clone(),
                source: source.clone(),
                sha: sha.clone(),
                channel: channel.to_owned(),
                api_version,
                lastdb_build: build.clone(),
                access: Some(declared_access(&listed, &m.access)?),
                audience: Some(
                    m.audience
                        .listing_name()
                        .ok_or("unsupported app audience")?
                        .to_owned(),
                ),
                dependencies: Some(super::publish_links::manifest_dependencies(&m)?),
                indexers,
                indexer,
                description: Some(m.metadata.description.clone()),
                publisher_delegation: None,
            };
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
    target: PublishTarget<'_>,
    app_id: &str,
    listed: &[ListedSchema],
) -> Result<(String, u32), String> {
    let (home, node, checked) = match target {
        PublishTarget::Compiled => {
            return Ok((
                lastdb_node::version::build_version().to_owned(),
                lastdb_api::APP_API_VERSION,
            ));
        }
        PublishTarget::RequireOwner(home) => (home, registry::running_node(home)?, None),
        PublishTarget::Preview {
            home,
            node,
            checked,
        } => (home, node, Some(checked)),
    };
    if let Some(notes) = held_schema_notes(home, &node, app_id, listed, checked.is_none())? {
        if let Some(checked) = checked {
            *checked = true;
        }
        for note in notes {
            eprintln!("{note}");
        }
    }
    Ok((node.build, node.app_api_version))
}

pub(super) fn publish_interface(home: &Path, input: &PublishArgs) -> Result<(), String> {
    if let Some(path) = &input.prepare {
        let payload = publish_payload(home, input)?;
        let pretty = serde_json::to_string_pretty(&payload)
            .map_err(|e| format!("encode prepared app declaration: {e}"))?;
        crate::write_new_private_file(path, pretty.as_bytes(), "prepared app declaration")?;
        if input.json {
            println!("{pretty}");
        } else {
            println!("Validated unsigned app declaration; nothing published");
        }
        return Ok(());
    }
    if input.profile_only {
        print_pretty_json(&super::publish_profile::publish_only(home, input)?);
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
    (response.status == "listed")
        .then_some(())
        .ok_or_else(|| "registry did not list the app".into())
}

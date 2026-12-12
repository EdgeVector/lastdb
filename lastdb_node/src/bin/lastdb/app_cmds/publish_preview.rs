//! Local preflight for a registry submission.

use super::{
    interface_publish::build_publish_payload, publish_tarball::create_source_tarball, registry,
    PublishArgs,
};
use lastdb_cloud_api::registry::PublishAppRequest;
use serde::Serialize;
use std::path::Path;

fn validate(home: &Path, args: &PublishArgs) -> Result<PreviewSummary, (&'static str, String)> {
    if !matches!(args.env.as_deref(), None | Some("dev" | "prod")) {
        return Err(("declaration", "--env must be dev or prod".into()));
    }
    let node_checked = registry::running_node(home).source == "socket";
    let listing = build_publish_payload(node_checked.then_some(home), args, args.env.as_deref())
        .map_err(|error| ("declaration", error))?;
    let manifest = args
        .manifest
        .canonicalize()
        .map_err(|error| ("install_plan", error.to_string()))?;
    let root = manifest
        .parent()
        .ok_or(("install_plan", "manifest parent is missing".into()))?;
    let (app, version, sha) = (&listing.app_id, &listing.app_version, &listing.sha);
    let (gz_bytes, tarball_sha256) =
        create_source_tarball(&manifest, sha).map_err(|error| ("tarball", error))?;
    let skills =
        registry::preflight_tarball(&gz_bytes, app, version).map_err(|error| ("tarball", error))?;
    let plan = registry::local_install_plan(root, app).map_err(|error| ("install_plan", error))?;
    Ok(PreviewSummary {
        ok: true,
        node_checked,
        tarball: PreviewTarball {
            size: gz_bytes.len(),
            tarball_sha256,
        },
        listing,
        skills,
        install: plan.install,
    })
}

/// The `--json` report of a publish preview.
#[derive(Serialize)]
struct PreviewSummary {
    ok: bool,
    node_checked: bool,
    listing: PublishAppRequest,
    skills: Vec<registry::skills::Skill>,
    tarball: PreviewTarball,
    install: registry::managed_manifest::InstallPlan,
}

/// What `lastdb app publish --preview --json` prints when a stage fails. Fields are in sorted
/// order, the key order the output had when it was built as a JSON object.
#[derive(Serialize)]
struct PreviewFailed<'a> {
    error: &'a str,
    ok: bool,
    stage: &'static str,
}

#[derive(Serialize)]
struct PreviewTarball {
    size: usize,
    tarball_sha256: String,
}

pub(super) fn run(home: &Path, args: &PublishArgs) -> Result<(), String> {
    match validate(home, args) {
        Ok(report) => {
            if args.json {
                println!("{}", serde_json::to_string(&report).unwrap_or_default());
            } else {
                println!(
                    "Validated registry declaration, source tarball ({} bytes), and install plan for {}.",
                    report.tarball.size, report.listing.app_id
                );
            }
            Ok(())
        }
        Err((stage, error)) => {
            if args.json {
                let failed = PreviewFailed {
                    error: &error,
                    ok: false,
                    stage,
                };
                println!("{}", serde_json::to_string(&failed).unwrap_or_default());
            }
            Err(format!("{stage}: {error}"))
        }
    }
}

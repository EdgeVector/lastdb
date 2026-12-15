//! Local preflight for a registry submission.

use super::{
    interface_publish::build_publish_payload, publish_tarball::create_source_tarball, registry,
    PublishArgs,
};
use lastdb_api::cli::app_outputs::{PreviewFailed, PreviewStage, PreviewTarball};
use lastdb_api::tags::ConstFalse;
use lastdb_cloud_api::registry::AppReleaseStatement;
use std::path::Path;

fn validate(home: &Path, args: &PublishArgs) -> Result<PreviewSummary, (PreviewStage, String)> {
    if !matches!(args.env.as_deref(), None | Some("dev" | "prod")) {
        return Err((
            PreviewStage::Declaration,
            "--env must be dev or prod".into(),
        ));
    }
    let node_checked = registry::running_node(home).source == "socket";
    let listing = build_publish_payload(node_checked.then_some(home), args, args.env.as_deref())
        .map_err(|error| (PreviewStage::Declaration, error))?;
    let manifest = args
        .manifest
        .canonicalize()
        .map_err(|error| (PreviewStage::InstallPlan, error.to_string()))?;
    let root = manifest.parent().ok_or((
        PreviewStage::InstallPlan,
        "manifest parent is missing".into(),
    ))?;
    let (app, version, sha) = (&listing.app_id, &listing.app_version, &listing.sha);
    let (gz_bytes, tarball_sha256) =
        create_source_tarball(&manifest, sha).map_err(|error| (PreviewStage::Tarball, error))?;
    let skills = registry::preflight_tarball(&gz_bytes, app, version)
        .map_err(|error| (PreviewStage::Tarball, error))?;
    let plan = registry::local_install_plan(root, app)
        .map_err(|error| (PreviewStage::InstallPlan, error))?;
    Ok(PreviewSummary {
        ok: lastdb_api::ConstTrue,
        node_checked,
        tarball: PreviewTarball {
            size: u64::try_from(gz_bytes.len()).unwrap_or(u64::MAX),
            tarball_sha256,
        },
        listing,
        skills: skills.into_iter().map(|skill| skill.details).collect(),
        install: plan.install,
    })
}

/// The `--json` report of a publish preview.
type PreviewSummary = lastdb_api::cli::app_outputs::PreviewSummary<AppReleaseStatement>;

pub(super) fn run(home: &Path, args: &PublishArgs) -> Result<(), String> {
    match validate(home, args) {
        Ok(report) => {
            if args.json {
                println!(
                    "{}",
                    serde_json::to_string(&report).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "Validated registry declaration, source tarball ({} bytes), and install plan for {}.",
                    report.tarball.size, report.listing.app_id
                );
            }
            Ok(())
        }
        Err((stage, error)) => {
            let diagnostic = format!("{}: {error}", stage.as_str());
            if args.json {
                let failed = PreviewFailed {
                    error,
                    ok: ConstFalse,
                    stage,
                };
                println!(
                    "{}",
                    serde_json::to_string(&failed).map_err(|e| e.to_string())?
                );
            }
            Err(diagnostic)
        }
    }
}

//! Local preflight for a registry submission.

use super::{
    interface_publish::build_publish_payload, publish_tarball::create_source_tarball, registry,
    PublishArgs,
};
use serde_json::{json, Value};
use std::path::Path;

fn validate(home: &Path, args: &PublishArgs) -> Result<Value, (&'static str, String)> {
    if !matches!(args.env.as_deref(), None | Some("dev" | "prod")) {
        return Err(("declaration", "--env must be dev or prod".into()));
    }
    let node_checked = matches!(registry::running_node(home), Ok((_, "socket", ..)));
    let listing = build_publish_payload(node_checked.then_some(home), args, args.env.as_deref())
        .map_err(|error| ("declaration", error))?;
    let manifest = args
        .manifest
        .canonicalize()
        .map_err(|error| ("install_plan", error.to_string()))?;
    let root = manifest
        .parent()
        .ok_or(("install_plan", "manifest parent is missing".into()))?;
    let app = listing["app_id"]
        .as_str()
        .ok_or(("declaration", "manifest requires app_id".into()))?;
    let version = listing["app_version"]
        .as_str()
        .ok_or(("declaration", "manifest requires app_version".into()))?;
    let sha = listing["sha"]
        .as_str()
        .ok_or(("declaration", "manifest requires sha".into()))?;
    let (gz_bytes, tarball_sha256) =
        create_source_tarball(&manifest, sha).map_err(|error| ("tarball", error))?;
    let skills =
        registry::preflight_tarball(&gz_bytes, app, version).map_err(|error| ("tarball", error))?;
    let plan = registry::local_install_plan(root, app).map_err(|error| ("install_plan", error))?;
    Ok(json!({
        "ok": true,
        "node_checked": node_checked,
        "listing": listing,
        "skills": skills,
        "tarball": {
            "size": gz_bytes.len(),
            "tarball_sha256": tarball_sha256,
        },
        "install": plan["install"],
    }))
}

pub(super) fn run(home: &Path, args: &PublishArgs) -> Result<(), String> {
    match validate(home, args) {
        Ok(report) => {
            if args.json {
                println!("{report}");
            } else {
                println!(
                    "Validated registry declaration, source tarball ({} bytes), and install plan for {}.",
                    report["tarball"]["size"],
                    report["listing"]["app_id"].as_str().unwrap_or("app")
                );
            }
            Ok(())
        }
        Err((stage, error)) => {
            if args.json {
                println!("{}", json!({"ok": false, "stage": stage, "error": error}));
            }
            Err(format!("{stage}: {error}"))
        }
    }
}

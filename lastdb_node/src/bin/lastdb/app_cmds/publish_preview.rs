//! Local preflight for a registry submission.

use super::{
    interface_publish::build_publish_payload, publish_tarball::validate_source_tarball, registry,
    PublishArgs,
};
use serde_json::{json, Value};
use std::path::Path;

fn validate(args: &PublishArgs) -> Result<Value, (&'static str, String)> {
    if !matches!(args.env.as_deref(), None | Some("dev" | "prod")) {
        return Err(("declaration", "--env must be dev or prod".into()));
    }
    let listing =
        build_publish_payload(None, args, None).map_err(|error| ("declaration", error))?;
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
    let checkout = super::interface_publish::git(root, &["rev-parse", "--show-toplevel"])
        .map_err(|error| ("install_plan", error))?;
    let checkout_root = Path::new(&checkout)
        .canonicalize()
        .map_err(|error| ("install_plan", error.to_string()))?;
    if checkout_root.join("lastdb-app.json") != manifest {
        return Err(("install_plan", "use lastdb-app.json at the Git root".into()));
    }
    let plan = registry::local_install_plan(root, app).map_err(|error| ("install_plan", error))?;
    let sha = listing["sha"]
        .as_str()
        .ok_or(("declaration", "publish payload requires sha".into()))?;
    validate_source_tarball(&manifest, sha).map_err(|error| ("source_tarball", error))?;
    Ok(json!({"ok": true, "listing": listing, "install": plan["install"]}))
}

pub(super) fn run(args: &PublishArgs) -> Result<(), String> {
    match validate(args) {
        Ok(report) => {
            if args.json {
                println!("{report}");
            } else {
                println!(
                    "Validated registry declaration, source tarball, and install plan for {}.",
                    report["listing"]["app_id"]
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

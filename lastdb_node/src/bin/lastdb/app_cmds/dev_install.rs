//! Install an app from a local checkout on a node of a `lastdb dev` session.
//!
//! It runs the installer's own steps for a listed app: the schemas the manifest
//! names are placed on the node, and the access the manifest declares is
//! registered. Nothing is signed or listed, so no registry check applies and none
//! is weakened. The node keeps the grant, and the app socket holds the app to it.

use super::interface_publish::{declared_access, listed_schemas};
use super::*;
use crate::dev::{CheckPhase, InstallArgs};
use serde::Serialize;

/// What a checkout install prints.
#[derive(Serialize)]
struct DevInstallOutput {
    app: String,
    schemas: Vec<String>,
    data: std::path::PathBuf,
}

pub(super) fn install(home: &Path, args: &InstallArgs) -> Result<(), String> {
    let dir = args.dir.as_path();
    if std::env::var("LASTDB_DEV_ACTIVE").as_deref() != Ok("1") {
        return Err(
            "install from a checkout works only on a node of a lastdb dev session; start the command with lastdb dev exec"
                .into(),
        );
    }
    let path = dir.join("lastdb-app.json");
    let manifest = registry::managed_manifest::parse_manifest(
        &std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?,
    )
    .map_err(|e| format!("{}: {e}", path.display()))?;
    let app_id = manifest.app_id.as_str();
    if !registry::valid_app_id(app_id) {
        return Err("invalid app_id".into());
    }
    let listed = listed_schemas(&manifest)?;
    let access = declared_access(&listed, &manifest.access)?;
    match args.check_phase {
        Some(CheckPhase::Prepare) => {
            print_pretty_json(&registry::local_install_plan(dir, app_id)?);
            return Ok(());
        }
        Some(CheckPhase::Install) => registry::validate_local_install_links(dir, app_id)?,
        None => {}
    }
    registry::place_manifest_schemas(dir, app_id, home, &access)?;
    registry::register_access(home, app_id, &access)?;
    let data = host::app_root(app_id)?.join("data");
    let out = DevInstallOutput {
        app: app_id.to_owned(),
        schemas: listed.iter().map(|l| l.name.clone()).collect(),
        data,
    };
    print_pretty_json(&out);
    Ok(())
}

//! Verify that an unpacked source `lastdb-app.json` matches the signed `ListEntry`
//! across `version`, `access` (`read`, `write`, `extensions`), and `dependencies`.

use std::collections::BTreeSet;
use std::path::Path;

use app_identity_crypto::{
    Access, Dependencies, DependencyDeclaration as _, DependencyRequirements as _, SchemaSet,
    ALL_SCHEMAS,
};
use lastdb_api::access::{ManifestAccess, ManifestSchemaSide};

use super::{managed_manifest, ListEntry};

pub(crate) fn check_manifest(source: &Path, entry: &ListEntry) -> Result<(), String> {
    let manifest = managed_manifest::load_manifest(source)?;
    if manifest.version != entry.app_version {
        return Err("source manifest version differs from the signed listing".into());
    }
    let Some(signed_access) = entry.access.as_ref() else {
        return Err("source manifest declares access absent from the signed listing".into());
    };
    check_access_equals(&manifest.access, signed_access)?;
    let declared =
        Dependencies::Ranges(manifest.dependencies.clone()).requirements(&entry.app_id)?;
    if declared != entry.dependency_requirements()? {
        return Err("source manifest dependency ranges differ from the signed listing".into());
    }
    Ok(())
}

fn check_access_equals(decl: &ManifestAccess, signed: &Access) -> Result<(), String> {
    check_side_equals(&decl.read, "read", &signed.read)?;
    check_side_equals(&decl.write, "write", &signed.write)?;
    let manifest_exts: BTreeSet<&str> = decl.extensions.0.iter().map(String::as_str).collect();
    let signed_exts: BTreeSet<&str> = signed.extensions.iter().map(String::as_str).collect();
    if manifest_exts != signed_exts {
        return Err("source manifest `access.extensions` differs from the signed listing".into());
    }
    Ok(())
}

fn check_side_equals(
    side: &ManifestSchemaSide,
    key: &str,
    signed_side: &SchemaSet,
) -> Result<(), String> {
    let equal = match (side, signed_side) {
        (ManifestSchemaSide::All(_), SchemaSet::All(s)) => s == ALL_SCHEMAS,
        (ManifestSchemaSide::Names(names), SchemaSet::Named(signed_map)) => {
            let names: BTreeSet<&str> = names.0.iter().map(String::as_str).collect();
            names.len() == signed_map.len()
                && names.iter().all(|name| signed_map.contains_key(*name))
        }
        _ => false,
    };
    if equal {
        Ok(())
    } else {
        Err(format!(
            "source manifest `access.{key}` differs from the signed listing"
        ))
    }
}

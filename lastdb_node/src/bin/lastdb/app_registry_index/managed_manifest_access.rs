//! Verify that an unpacked source `lastdb-app.json` matches the signed `ListEntry`
//! across `version`, `access` (`read`, `write`, `extensions`), and `dependencies`.

use std::collections::BTreeSet;
use std::path::Path;

use app_identity_crypto::{
    Access, Dependencies, DependencyDeclaration as _, DependencyRequirements as _, SchemaSet,
    ALL_SCHEMAS,
};
use serde_json::Value;

use super::{managed_manifest, str_err, ListEntry};

pub(crate) fn check_manifest(source: &Path, entry: &ListEntry) -> Result<(), String> {
    let manifest: Value =
        serde_json::from_slice(&managed_manifest::read_manifest(source)?).map_err(str_err)?;
    if manifest["version"].as_str() != Some(entry.app_version.as_str()) {
        return Err("source manifest version differs from the signed listing".into());
    }
    let manifest_access = manifest.get("access").filter(|v| !v.is_null());
    match (entry.access.as_ref(), manifest_access) {
        (None, None) => {}
        (Some(_), None) => return Err("source manifest requires access".into()),
        (None, Some(_)) => {
            return Err("source manifest declares access absent from the signed listing".into());
        }
        (Some(signed_access), Some(decl)) => check_access_equals(decl, signed_access)?,
    }
    let declared = manifest
        .get("dependencies")
        .filter(|v| !v.is_null())
        .map(|value| serde_json::from_value::<Dependencies>(value.clone()).map_err(str_err))
        .transpose()?
        .map(|dependencies| dependencies.requirements(&entry.app_id))
        .transpose()?
        .unwrap_or_default();
    if declared != entry.dependency_requirements()? {
        return Err("source manifest dependency ranges differ from the signed listing".into());
    }
    Ok(())
}

fn check_access_equals(decl: &Value, signed: &Access) -> Result<(), String> {
    let Some(obj) = decl.as_object() else {
        return Err("source manifest `access` must be an object".into());
    };
    if obj
        .keys()
        .any(|k| !matches!(k.as_str(), "read" | "write" | "extensions"))
    {
        return Err("source manifest `access` contains unrecognized fields".into());
    }
    check_side_equals(decl, "read", &signed.read)?;
    check_side_equals(decl, "write", &signed.write)?;
    check_extensions_equals(decl, &signed.extensions)
}

fn check_side_equals(decl: &Value, key: &str, signed_side: &SchemaSet) -> Result<(), String> {
    let Some(val) = decl.get(key) else {
        return Err(format!(
            "source manifest `access.{key}` differs from the signed listing"
        ));
    };
    if val.as_str() == Some(ALL_SCHEMAS) {
        return match signed_side {
            SchemaSet::All(s) if s == ALL_SCHEMAS => Ok(()),
            _ => Err(format!(
                "source manifest `access.{key}` differs from the signed listing"
            )),
        };
    }
    let Some(items) = val.as_array() else {
        return Err(format!(
            "source manifest `access.{key}` must be a list of schema names or \"*\""
        ));
    };
    let mut names = BTreeSet::new();
    for item in items {
        let Some(name) = item.as_str() else {
            return Err(format!(
                "source manifest `access.{key}` entries must be strings"
            ));
        };
        names.insert(name);
    }
    match signed_side {
        SchemaSet::Named(signed_map)
            if names.len() == signed_map.len()
                && names.iter().all(|name| signed_map.contains_key(*name)) =>
        {
            Ok(())
        }
        _ => Err(format!(
            "source manifest `access.{key}` differs from the signed listing"
        )),
    }
}

fn check_extensions_equals(decl: &Value, signed_extensions: &[String]) -> Result<(), String> {
    let Some(items) = decl.get("extensions").and_then(Value::as_array) else {
        return Err("source manifest `access.extensions` differs from the signed listing".into());
    };
    let mut manifest_exts = BTreeSet::new();
    for item in items {
        let Some(ext) = item.as_str() else {
            return Err("source manifest `access.extensions` entries must be strings".into());
        };
        manifest_exts.insert(ext);
    }
    let signed_exts: BTreeSet<&str> = signed_extensions.iter().map(String::as_str).collect();
    if manifest_exts != signed_exts {
        return Err("source manifest `access.extensions` differs from the signed listing".into());
    }
    Ok(())
}

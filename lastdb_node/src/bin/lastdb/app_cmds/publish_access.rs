//! Manifest `access` expansion and unauthenticated public-source reachability preflight.

use std::path::Path;
use std::process::{Command, Stdio};

use serde_json::{json, Value};

use super::ListedSchema;

enum ManifestSide {
    All,
    Names(Vec<String>),
}

/// Turn the manifest's access block into the listing's: each schema name gains
/// the definition ID of the manifest's own declaration of it, the id the node
/// reports once it stores that schema. `"*"` is allowed at every app API
/// version and stays `"*"`.
pub(in crate::app_cmds) fn declared_access(
    listed: &[ListedSchema],
    decl: &Value,
) -> Result<Value, String> {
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
                .find_map(|l| (l.name == *name).then(|| (name.clone(), json!(l.definition_id))))
                .ok_or_else(|| {
                    format!("access names schema '{name}', but the manifest does not declare it")
                })
        })
        .collect::<Result<serde_json::Map<String, Value>, String>>()
        .map(Value::Object)
}

/// For a live public publish without an uploaded signed source tarball, verify that
/// `source` is publicly reachable without GitHub credentials.
pub(in crate::app_cmds) fn verify_public_source_reachable(
    payload: &Value,
    tarball_uploaded: bool,
) -> Result<(), String> {
    if tarball_uploaded {
        return Ok(());
    }
    let audience = payload
        .get("audience")
        .and_then(Value::as_str)
        .unwrap_or("public");
    if audience != "public" {
        return Ok(());
    }
    let source = payload["source"]
        .as_str()
        .ok_or("publish payload missing source")?;
    let sha = payload["sha"]
        .as_str()
        .ok_or("publish payload missing sha")?;
    let program = [
        "/usr/bin/git",
        "/opt/homebrew/bin/git",
        "/usr/local/bin/git",
    ]
    .into_iter()
    .find(|candidate| Path::new(candidate).is_file())
    .unwrap_or("/usr/bin/git");
    let out = Command::new(program)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ASKPASS", "/bin/echo")
        .env("SSH_ASKPASS", "/bin/echo")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_COUNT", "0")
        .env("GIT_HTTP_LOW_SPEED_LIMIT", "1000")
        .env("GIT_HTTP_LOW_SPEED_TIME", "15")
        .stdin(Stdio::null())
        .args([
            "-c",
            "credential.helper=",
            "-c",
            "http.extraHeader=",
            "-c",
            "core.hooksPath=/dev/null",
            "ls-remote",
            "--",
            source,
            sha,
        ])
        .output()
        .map_err(|e| format!("failed to run git ls-remote for '{source}': {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "public source repository '{source}' is not reachable without credentials; make the repository public, attach a signed source tarball, or publish with \"audience\": \"private\""
        ));
    }
    Ok(())
}

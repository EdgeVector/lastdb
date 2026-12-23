//! A command name belongs to one installed app.
//!
//! Install refuses a name another app already lists, and it refuses to replace
//! a path in `~/.local/bin` that this app did not install. The check runs
//! before activation moves `current`, so the manifest being installed cannot
//! claim a name by itself.

use std::collections::HashSet;
use std::fs;
use std::path::{Component, Path, PathBuf};

use serde::Deserialize;

use super::managed;
use super::managed_manifest::{self, InstallPlan, InstallPlanExt as _};
use super::{str_err, valid_app_id};

#[derive(Deserialize)]
struct LegacyCommandManifest {
    app_id: String,
    install: LegacyCommandInstall,
}

#[derive(Deserialize)]
struct LegacyCommandInstall {
    links: Vec<LegacyCommandLink>,
}

#[derive(Deserialize)]
struct LegacyCommandLink {
    command: String,
}

/// Commands the active install and the retained previous install already list.
pub(super) fn owned_commands(root: &Path, app: &str) -> Result<HashSet<String>, String> {
    let mut names = HashSet::new();
    if root.join("current").symlink_metadata().is_ok() {
        let dir = installed_version(root, "current").ok_or_else(|| {
            format!("installed app '{app}' current is outside its version directory")
        })?;
        add_listed(&dir, app, &mut names)?;
    }
    // `previous` is retained history. A broken copy must not block an upgrade
    // of the active install.
    if let Some(dir) = installed_version(root, "previous") {
        add_listed(&dir, app, &mut names).ok();
    }
    Ok(names)
}

/// Refuse when another installed app lists a command, or when its path in
/// `~/.local/bin` is not a link this app installed.
pub(super) fn ensure_available(
    root: &Path,
    app: &str,
    plan: &InstallPlan,
    owned: &HashSet<String>,
) -> Result<(), String> {
    let bin = managed_manifest::bin_root()?;
    for link in &plan.links {
        if let Some(other) = other_owner(&link.command, app)? {
            return Err(format!(
                "command '{}' belongs to installed app '{other}'",
                link.command
            ));
        }
        ensure_replaceable(&bin, root, &link.command, owned)?;
    }
    Ok(())
}

/// Refuse to replace one command path this app did not install.
pub(super) fn ensure_replaceable(
    bin: &Path,
    root: &Path,
    command: &str,
    owned: &HashSet<String>,
) -> Result<(), String> {
    ensure_no_foreign_case_collision(bin, root, command, owned)?;
    let path = bin.join(command);
    match path.symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(str_err(error)),
        Ok(meta) if meta.file_type().is_symlink() => {
            if installed_by_app(&path, root, bin, command, owned)? {
                return Ok(());
            }
        }
        Ok(_) => {}
    }
    Err(format!(
        "refusing to replace {}: it is not a command link installed by this app",
        path.display()
    ))
}

fn ensure_no_foreign_case_collision(
    bin: &Path,
    root: &Path,
    command: &str,
    owned: &HashSet<String>,
) -> Result<(), String> {
    let entries = match fs::read_dir(bin) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(str_err(error)),
    };
    for entry in entries {
        let entry = entry.map_err(str_err)?;
        let Some(existing) = entry.file_name().into_string().ok() else {
            continue;
        };
        if existing == command || !existing.eq_ignore_ascii_case(command) {
            continue;
        }
        let existing_path = entry.path();
        let meta = existing_path.symlink_metadata().map_err(str_err)?;
        if !meta.file_type().is_symlink()
            || !installed_by_app(&existing_path, root, bin, &existing, owned)?
        {
            return Err(format!(
                "refusing to install command '{command}': case-colliding path {} is not a command link installed by this app",
                existing_path.display()
            ));
        }
    }
    Ok(())
}

fn installed_version(root: &Path, name: &str) -> Option<PathBuf> {
    let versions = fs::canonicalize(root.join("versions")).ok()?;
    let dir = fs::canonicalize(root.join(name)).ok()?;
    dir.starts_with(versions).then_some(dir)
}

fn add_listed(dir: &Path, app: &str, names: &mut HashSet<String>) -> Result<(), String> {
    let commands = listed_commands(&dir.join("source"), app)
        .map_err(|error| format!("cannot read commands for installed app '{app}': {error}"))?;
    for command in commands {
        names.insert(command.to_ascii_lowercase());
    }
    Ok(())
}

fn listed_commands(source: &Path, app: &str) -> Result<Vec<String>, String> {
    let current_error = match InstallPlan::load(source, app) {
        Ok(plan) => {
            return Ok(plan
                .install
                .links
                .into_iter()
                .map(|link| link.command)
                .collect())
        }
        Err(error) => error,
    };
    let raw = managed_manifest::read_manifest(source)?;
    let value: serde_json::Value = serde_json::from_slice(&raw).map_err(str_err)?;
    // App API 1 manifests predate the manifest version field. A manifest that
    // declares any version stays subject to the current strict parser.
    if value.get("app_api_version").is_some() {
        return Err(current_error);
    }
    let legacy: LegacyCommandManifest = serde_json::from_value(value).map_err(str_err)?;
    if legacy.app_id != app {
        return Err("source manifest app_id differs from signed listing".into());
    }
    Ok(legacy
        .install
        .links
        .into_iter()
        .map(|link| link.command)
        .collect())
}

/// True when another installed app lists this command.
pub(super) fn listed_by_other(command: &str, app: &str) -> Result<bool, String> {
    Ok(other_owner(command, app)?.is_some())
}

fn other_owner(command: &str, app: &str) -> Result<Option<String>, String> {
    let apps = managed::apps_root()?;
    let entries = match fs::read_dir(&apps) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(str_err(error)),
    };
    let mut found: Option<String> = None;
    for entry in entries {
        let entry = entry.map_err(str_err)?;
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        if name == app || !valid_app_id(&name) {
            continue;
        }
        if !lists_command(&entry.path().join("current"), &name, command) {
            continue;
        }
        found = Some(match found {
            Some(prev) if prev < name => prev,
            _ => name,
        });
    }
    Ok(found)
}

fn lists_command(current: &Path, app: &str, command: &str) -> bool {
    let Ok(receipt) = managed::receipt(current) else {
        return false;
    };
    if receipt.app_id != app {
        return false;
    }
    listed_commands(&current.join("source"), app)
        .ok()
        .is_some_and(|commands| {
            commands
                .iter()
                .any(|listed| listed.eq_ignore_ascii_case(command))
        })
}

fn installed_by_app(
    path: &Path,
    root: &Path,
    bin: &Path,
    command: &str,
    owned: &HashSet<String>,
) -> Result<bool, String> {
    let target = fs::read_link(path).map_err(str_err)?;
    if inside_app(&target, root) {
        return Ok(true);
    }
    if !points_to_lastdb_launcher(path, &target, bin) {
        return Ok(false);
    }
    if owned.contains(&command.to_ascii_lowercase()) {
        return Ok(true);
    }
    if super::reserved::is_reserved_command(command) {
        return Ok(false);
    }
    no_corrupt_sibling_installs(root)
}

fn no_corrupt_sibling_installs(self_root: &Path) -> Result<bool, String> {
    let apps = managed::apps_root()?;
    let entries = match fs::read_dir(&apps) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(true),
        Err(error) => return Err(str_err(error)),
    };
    let self_name = self_root.file_name().and_then(std::ffi::OsStr::to_str);
    for entry in entries {
        let entry = entry.map_err(str_err)?;
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        if Some(name.as_str()) == self_name || !valid_app_id(&name) {
            continue;
        }
        let current = entry.path().join("current");
        if current.symlink_metadata().is_err() {
            continue;
        }
        let Ok(receipt) = managed::receipt(&current) else {
            return Ok(false);
        };
        if receipt.app_id != name || listed_commands(&current.join("source"), &name).is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn points_to_lastdb_launcher(path: &Path, target: &Path, bin: &Path) -> bool {
    let launcher = bin.join("lastdb");
    if target == launcher || (target.is_relative() && bin.join(target) == launcher) {
        return true;
    }
    let Ok(canon_path) = fs::canonicalize(path) else {
        return false;
    };
    if fs::canonicalize(&launcher).is_ok_and(|canon_launcher| canon_path == canon_launcher) {
        return true;
    }
    std::env::current_exe()
        .and_then(fs::canonicalize)
        .is_ok_and(|canon_exe| canon_path == canon_exe)
}

pub(super) fn inside_app(target: &Path, root: &Path) -> bool {
    if !target.is_absolute()
        || target
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return false;
    }
    if let (Ok(target), Ok(root)) = (fs::canonicalize(target), fs::canonicalize(root)) {
        return target.starts_with(root);
    }
    target.starts_with(root)
}

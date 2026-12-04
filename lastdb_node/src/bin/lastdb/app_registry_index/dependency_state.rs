//! Installed dependency constraints and serialization of app-set changes.

use std::collections::BTreeMap;
use std::fs::{self, File};

use super::managed::{self, ManagedReceipt};
use super::{str_err, ListEntry, RECEIPT_FILE};
use app_identity_crypto::DependencyRequirements;

pub(crate) fn lock() -> Result<File, String> {
    let root = managed::apps_root()?;
    fs::create_dir_all(&root).map_err(str_err)?;
    let file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(disk_format::layout::DEPENDENCY_INSTALL_LOCK_FILE))
        .map_err(str_err)?;
    // Concurrent first-party installs share commands and reverse constraints.
    // Serialize the entire app-set transaction with the operating system lock,
    // rather than failing another valid install merely because it arrived first.
    file.lock()
        .map_err(|e| format!("cannot lock the installed app set: {e}"))?;
    Ok(file)
}

pub(crate) fn installed() -> Result<BTreeMap<String, ManagedReceipt>, String> {
    load_installed(true)
}

pub(crate) fn installed_quiet() -> Result<BTreeMap<String, ManagedReceipt>, String> {
    load_installed(false)
}

fn load_installed(warn: bool) -> Result<BTreeMap<String, ManagedReceipt>, String> {
    let root = managed::apps_root()?;
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(str_err(e)),
    };
    let mut out = BTreeMap::new();
    for entry in entries {
        let entry = entry.map_err(str_err)?;
        let Some(app) = entry.file_name().into_string().ok() else {
            continue;
        };
        if !super::valid_app_id(&app) || !entry.path().join("current").exists() {
            continue;
        }
        let current = entry.path().join("current");
        if !current.join(RECEIPT_FILE).is_file() {
            if warn {
                eprintln!(
                    "warning: skipping installed app '{app}' with missing install receipt; run `lastdb app remove {app}` or reinstall it"
                );
            }
            continue;
        }
        let receipt = match managed::receipt(&current) {
            Ok(receipt) => receipt,
            Err(error) => {
                if warn {
                    eprintln!(
                        "warning: skipping installed app '{app}' with unreadable install receipt ({error}); run `lastdb app remove {app}` or reinstall it"
                    );
                }
                continue;
            }
        };
        if receipt.app_id != app {
            if warn {
                eprintln!(
                    "warning: skipping installed app '{app}' whose receipt names '{}'; run `lastdb app remove {app}` or reinstall it",
                    receipt.app_id
                );
            }
            continue;
        }
        out.insert(app, receipt);
    }
    Ok(out)
}

/// A removal or rollback must leave every valid installed app's declared contract
/// involving `app` (and any dependencies of `replacement`) valid.
pub(crate) fn check_change(app: &str, replacement: Option<&ListEntry>) -> Result<(), String> {
    let mut selected: BTreeMap<_, _> = installed()?
        .into_iter()
        .map(|(id, receipt)| (id, receipt.listing))
        .collect();
    selected.remove(app);
    for (parent, entry) in &selected {
        let legacy = matches!(
            entry.dependencies,
            Some(app_identity_crypto::Dependencies::Legacy(_))
        );
        for (dependency, range) in entry.dependency_requirements()? {
            if dependency != app {
                continue;
            }
            let target = replacement.ok_or_else(|| {
                format!(
                    "'{parent}' requires '{dependency}' {range}; the dependency would be missing"
                )
            })?;
            if !app_identity_crypto::dependency_satisfies(&target.app_version, &range, legacy)? {
                return Err(format!(
                    "'{parent}' requires '{dependency}' {range}, but the selected version is {}",
                    target.app_version
                ));
            }
        }
    }
    if let Some(entry) = replacement {
        let legacy = matches!(
            entry.dependencies,
            Some(app_identity_crypto::Dependencies::Legacy(_))
        );
        for (dependency, range) in entry.dependency_requirements()? {
            let target = selected.get(&dependency).ok_or_else(|| {
                format!("'{app}' requires '{dependency}' {range}; the dependency would be missing")
            })?;
            if !app_identity_crypto::dependency_satisfies(&target.app_version, &range, legacy)? {
                return Err(format!(
                    "'{app}' requires '{dependency}' {range}, but the selected version is {}",
                    target.app_version
                ));
            }
        }
    }
    Ok(())
}

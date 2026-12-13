//! Find every installed version of the app (`current`, `previous` and `versions/`) and read
//! its receipt and install plan. A symlink out of the app directory, or a version that may
//! have started services this command cannot see, refuses the removal.

use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use super::super::managed;
use super::super::managed_manifest::{InstallPlan, InstallPlanExt as _};
use super::super::{str_err, RECEIPT_FILE};
use super::{CollectOpts, Held};

pub(super) fn collect(root: &Path, app: &str, opts: CollectOpts) -> Result<Vec<Held>, String> {
    let mut seen = BTreeSet::new();
    let mut held = Vec::new();
    real_versions(root)?;
    for name in ["current", "previous"] {
        if let Some(dir) = resolved_link(root, name)? {
            consider(&dir, app, opts, &mut seen, &mut held)?;
        }
    }
    let versions = root.join("versions");
    if versions.symlink_metadata().is_ok() {
        for entry in fs::read_dir(&versions).map_err(str_err)? {
            let entry = entry.map_err(str_err)?;
            let path = entry.path();
            let kind = entry.file_type().map_err(str_err)?;
            if kind.is_symlink() {
                return Err(format!(
                    "refusing to remove {}: it is a symlink",
                    path.display()
                ));
            }
            if kind.is_dir() {
                consider(&path, app, opts, &mut seen, &mut held)?;
            }
        }
    }
    Ok(held)
}

fn real_versions(root: &Path) -> Result<(), String> {
    let path = root.join("versions");
    match path.symlink_metadata() {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(str_err(error)),
        Ok(meta) if meta.file_type().is_symlink() => Err(format!(
            "refusing to remove {}: it is a symlink",
            path.display()
        )),
        Ok(meta) if meta.is_dir() => Ok(()),
        Ok(_) => Err(format!(
            "refusing to remove {}: it is not a directory",
            path.display()
        )),
    }
}

fn resolved_link(root: &Path, name: &str) -> Result<Option<PathBuf>, String> {
    let path = root.join(name);
    let meta = match path.symlink_metadata() {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(str_err(error)),
        Ok(meta) => meta,
    };
    if !meta.file_type().is_symlink() {
        return Err(format!(
            "refusing to remove {}: it is not a symlink",
            path.display()
        ));
    }
    let Ok(dir) = fs::canonicalize(&path) else {
        return Ok(None);
    };
    let versions = root.join("versions");
    let base = fs::canonicalize(&versions).unwrap_or(versions);
    if !dir.starts_with(&base) {
        return Err(format!(
            "refusing to remove {}: it points outside {}",
            path.display(),
            root.join("versions").display()
        ));
    }
    Ok(Some(dir))
}

fn consider(
    dir: &Path,
    app: &str,
    opts: CollectOpts,
    seen: &mut BTreeSet<PathBuf>,
    held: &mut Vec<Held>,
) -> Result<(), String> {
    let dir = fs::canonicalize(dir).map_err(str_err)?;
    if !seen.insert(dir.clone()) {
        return Ok(());
    }
    let receipt = managed::receipt(&dir).ok();
    let corrupt_receipt = receipt.is_none() && dir.join(RECEIPT_FILE).is_file();
    let manifest = dir.join("source/lastdb-app.json");
    if !manifest.is_file() {
        if !opts.post_install_stopped && (opts.strict && receipt.is_some() || corrupt_receipt) {
            return Err(format!(
                "app '{app}' was not removed. {} has a receipt and no install manifest; stop any services it started and pass --post-install-stopped.",
                dir.display()
            ));
        }
        return Ok(());
    }
    let plan = match InstallPlan::load(&dir.join("source"), app) {
        Ok(plan) => plan,
        Err(error)
            if !opts.post_install_stopped
                && (opts.strict || receipt.is_some() || corrupt_receipt) =>
        {
            return Err(format!(
                "app '{app}' was not removed. The install manifest in {} could not be read ({error}), so this command cannot tell whether its steps start a service; pass --post-install-stopped if stopped.",
                dir.display()
            ));
        }
        Err(_) => return Ok(()),
    };
    if receipt.is_none() && !plan.post_install.is_empty() && !opts.post_install_stopped {
        return Err(format!(
            "app '{app}' was not removed. {} has post_install steps and no readable receipt, so this command cannot tell whether those steps ran; pass --post-install-stopped once stopped.",
            dir.display()
        ));
    }
    held.push(Held { dir, receipt, plan });
    Ok(())
}

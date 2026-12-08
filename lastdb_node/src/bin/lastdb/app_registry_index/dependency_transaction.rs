//! Prepare exact signed sources, then activate a dependency plan with recovery.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use app_identity_crypto::{DependencyDeclaration, DependencyRequirements};
use disk_format::dto_home::DependencyTransactionEntryFile as Original;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::managed::{self, ManagedReceipt};
use super::managed_manifest::{self, InstallPlan};
use super::{str_err, Resolution};

pub(crate) struct Prepared {
    pub row: Resolution,
    pub inactive: bool,
    pub prior: Option<ManagedReceipt>,
    pub instructions: Value,
    pub consent_needed: bool,
    consent_hash: String,
    stage: PathBuf,
    version: PathBuf,
}

impl Drop for Prepared {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.stage);
    }
}

pub(crate) fn prepare(
    row: Resolution,
    inactive: bool,
    prior: Option<ManagedReceipt>,
    accept_publisher: Option<&str>,
) -> Result<Prepared, String> {
    super::check_publisher(prior.as_ref(), &row, accept_publisher)?;
    if !row.trust.starts_with("pinned:") {
        return Err("managed activation requires the pinned registry key".into());
    }
    let allow_legacy_no_access = prior.as_ref().is_some_and(|p| p.listing.access.is_none());
    if row.entry.access.is_none() && !allow_legacy_no_access {
        return Err(format!(
            "app '{}' declares no LastDB access; every app listing must declare `access`",
            row.entry.app_id
        ));
    }
    let root = managed::app_root(&row.entry.app_id)?;
    fs::create_dir_all(&root).map_err(str_err)?;
    let stage = root.join(format!("stage-{}", std::process::id()));
    if stage.exists() {
        return Err(format!(
            "retained install staging directory: {}",
            stage.display()
        ));
    }
    let version = root
        .join(disk_format::layout::MANAGED_VERSIONS_DIR)
        .join(format!(
            "{}-{}",
            row.entry.sha,
            chrono::Utc::now().timestamp_micros()
        ));
    let mut prepared = Prepared {
        row,
        inactive,
        prior,
        instructions: Value::Null,
        consent_needed: false,
        consent_hash: String::new(),
        stage,
        version,
    };
    let source = prepared.stage.join("source");
    fs::create_dir_all(&prepared.stage).map_err(str_err)?;
    super::managed_tarball::fetch_source(&source, &prepared.row)?;
    check_manifest(&source, &prepared.row.entry)?;
    let plan = InstallPlan::load(&source, &prepared.row.entry.app_id)?;
    // A prepare step may build the command (for example dist/lastseek).
    // Validate its declared relative path now, and its resulting file after
    // the approved prepare steps in managed::stage_version.
    let hash = plan.consent_hash()?;
    prepared.consent_needed =
        prepared.prior.as_ref().is_none_or(|prior| {
            prior.consent_hash != hash
                || prior.inactive != inactive
                || super::access_widened(
                    prior.listing.access.as_ref(),
                    prepared.row.entry.access.as_ref(),
                    &prepared.row.entry.app_id,
                )
        }) || fs::read_to_string(root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE))
            .is_ok_and(|sha| sha.trim() == prepared.row.entry.sha);
    prepared.consent_hash = hash;
    prepared.instructions = serde_json::to_value(plan).map_err(str_err)?;
    Ok(prepared)
}

pub(crate) fn check_manifest(source: &Path, entry: &super::ListEntry) -> Result<(), String> {
    let manifest: Value =
        serde_json::from_slice(&managed_manifest::read_manifest(source)?).map_err(str_err)?;
    if manifest["version"].as_str() != Some(entry.app_version.as_str()) {
        return Err("source manifest version differs from the signed listing".into());
    }
    let manifest_has_access = manifest.get("access").is_some_and(|v| !v.is_null());
    if entry.access.is_some() != manifest_has_access {
        let msg = if entry.access.is_some() {
            "source manifest requires access"
        } else {
            "source manifest declares access absent from the signed listing"
        };
        return Err(msg.into());
    }
    let declared = manifest
        .get("dependencies")
        .filter(|v| !v.is_null())
        .map(|value| {
            serde_json::from_value::<app_identity_crypto::Dependencies>(value.clone())
                .map_err(str_err)
        })
        .transpose()?
        .map(|dependencies| dependencies.requirements(&entry.app_id))
        .transpose()?
        .unwrap_or_default();
    if declared != entry.dependency_requirements()? {
        return Err("source manifest dependency ranges differ from the signed listing".into());
    }
    Ok(())
}

pub(crate) fn plan_document(
    prepared: &[Prepared],
    selected: &[Resolution],
    installed: &BTreeMap<String, ManagedReceipt>,
    roots: &BTreeSet<String>,
    excluded: &BTreeSet<String>,
) -> Result<(Value, String), String> {
    let changes: Vec<_> = prepared
        .iter()
        .map(|p| {
            json!({
                "app": p.row.entry.app_id,
                "from": p.prior.as_ref().map(|r| &r.version),
                "to": p.row.entry.app_version,
                "sha": p.row.entry.sha,
                "publisher": p.row.entry.publisher_key,
                "channel": p.row.entry.channel,
                "dependency": !roots.contains(&p.row.entry.app_id),
                "inactive": p.inactive,
                "listing": p.row.entry,
                "install": p.instructions,
            })
        })
        .collect();
    let mut plan = json!({
        "excluded_apps": excluded,
        "changes": changes,
        "selected": selected.iter().map(|r| json!({
            "listing": r.entry,
            "index_hash": index_hash(&r.index),
            "trust": r.trust,
        })).collect::<Vec<_>>(),
        "installed": installed.iter().map(|(app, r)| (app, json!({
            "version": r.version,
            "sha": r.sha,
            "publisher": r.publisher,
            "channel": r.channel,
            "consent_hash": r.consent_hash,
            "inactive": r.inactive,
            "listing": r.listing,
            "index_hash": index_hash(&r.index),
            "trust": r.trust,
        }))).collect::<BTreeMap<_,_>>(),
    });
    let bytes = app_identity_crypto::canonicalize(&plan).map_err(str_err)?;
    let hash = format!("{:x}", Sha256::digest(bytes));
    plan["plan_hash"] = json!(hash);
    Ok((plan, hash))
}

fn index_hash(index: &str) -> String {
    format!("{:x}", Sha256::digest(index.as_bytes()))
}

fn journal_path() -> Result<PathBuf, String> {
    Ok(managed::apps_root()?.join(disk_format::layout::DEPENDENCY_TRANSACTION_FILE))
}

fn write_journal(originals: &[Original]) -> Result<(), String> {
    let path = journal_path()?;
    let tmp = path.with_extension(format!("new-{}", std::process::id()));
    let mut options = File::options();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(disk_format::layout::PRIVATE_FILE_MODE);
    }
    let mut file = options.open(&tmp).map_err(str_err)?;
    let bytes = serde_json::to_vec(originals).map_err(str_err)?;
    file.write_all(&bytes)
        .and_then(|()| file.sync_all())
        .map_err(str_err)?;
    fs::rename(tmp, path).map_err(str_err)
}

pub(crate) fn activate_all(
    prepared: &[Prepared],
    home: &Path,
    accept_install: bool,
) -> Result<Vec<ManagedReceipt>, String> {
    let originals = snapshot(prepared)?;
    write_journal(&originals)?;
    let mut installed = Vec::new();
    for p in prepared {
        match activate_one(p, home, accept_install) {
            Ok(receipt) => installed.push(receipt),
            Err(error) => {
                let restored = recover(home);
                return Err(format!(
                    "dependency installation failed: {error}; executable recovery: {}; schema, data and service effects of install steps may remain",
                    restored.map_or_else(
                        |e| format!("incomplete ({e}); retry the command to recover"),
                        |()| "completed".to_owned()
                    )
                ));
            }
        }
    }
    fs::remove_file(journal_path()?).map_err(str_err)?;
    for p in prepared {
        managed::prune(&managed::app_root(&p.row.entry.app_id)?)?;
    }
    Ok(installed)
}

fn snapshot(prepared: &[Prepared]) -> Result<Vec<Original>, String> {
    let mut originals = Vec::new();
    let mut commands = BTreeSet::new();
    for p in prepared {
        let root = managed::app_root(&p.row.entry.app_id)?;
        let plan = InstallPlan::load(&p.stage.join("source"), &p.row.entry.app_id)?;
        let owned = super::command_names::owned_commands(&root, &p.row.entry.app_id)?;
        super::command_names::ensure_available(&root, &p.row.entry.app_id, &plan, &owned)?;
        for link in &plan.links {
            if !commands.insert(link.command.to_ascii_lowercase()) {
                return Err(format!(
                    "two selected apps claim command '{}'",
                    link.command
                ));
            }
        }
        originals.push(Original {
            app: p.row.entry.app_id.clone(),
            current: fs::read_link(root.join("current")).ok(),
            previous: fs::read_link(root.join("previous")).ok(),
            commands: managed_manifest::snapshot(&plan)?,
            stage: p.stage.clone(),
        });
    }
    Ok(originals)
}

fn activate_one(p: &Prepared, home: &Path, accept_install: bool) -> Result<ManagedReceipt, String> {
    let root = managed::app_root(&p.row.entry.app_id)?;
    let _lock = managed::lock(&root)?;
    let receipt = managed::stage_version(
        &p.row,
        &p.stage,
        home,
        p.prior.as_ref(),
        managed::StageOptions {
            accept_install,
            inactive: p.inactive,
            expected_consent_hash: Some(&p.consent_hash),
            allow_local_checkout: false,
        },
    )?;
    fs::create_dir_all(root.join(disk_format::layout::MANAGED_VERSIONS_DIR)).map_err(str_err)?;
    fs::rename(&p.stage, &p.version).map_err(str_err)?;
    if let Err(error) = managed::activate(&root, &p.version, home, &receipt) {
        if fs::read_link(root.join("current")).ok().as_deref() != Some(p.version.as_path()) {
            let _ = fs::remove_dir_all(&p.version);
        }
        return Err(error);
    }
    let rejected = root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE);
    if rejected.exists() {
        fs::remove_file(rejected).map_err(str_err)?;
    }
    Ok(receipt)
}

/// Called with the app-set lock held, before a new operation reads its state.
pub(crate) fn recover(home: &Path) -> Result<(), String> {
    let path = journal_path()?;
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(str_err(e)),
    };
    let originals: Vec<Original> = serde_json::from_slice(&bytes).map_err(str_err)?;
    for original in &originals {
        restore(original, home)?;
    }
    fs::remove_file(path).map_err(str_err)
}

fn restore(original: &Original, home: &Path) -> Result<(), String> {
    let root = managed::app_root(&original.app)?;
    let versions_dir = root.join(disk_format::layout::MANAGED_VERSIONS_DIR);
    let active_before = fs::read_link(root.join("current")).ok();
    if let Some(target) = &original.current {
        if !target.starts_with(&versions_dir) {
            return Err("recovery target is outside the app version directory".into());
        }
        let valid_receipt = managed::receipt(target)
            .ok()
            .filter(|receipt| receipt.app_id == original.app);
        if active_before.as_deref() == Some(target.as_path()) {
            // `current` already matches `original.current` (either untouched or flipped back
            // by `undo_activation`). Reconcile the daemon grant without running
            // `managed::activate` / `probe`, so a failed grant rollback in `undo_activation`
            // cannot leak an expanded grant when recovery clears the journal.
            reconcile_prior_grant(home, &original.app, valid_receipt.as_ref())?;
        } else if let Some(receipt) = valid_receipt.as_ref() {
            managed::activate(&root, target, home, receipt)?;
        } else {
            // Unregister any partial new grant before flipping `current` back so a
            // transient daemon failure keeps `active_before != original.current` and
            // retries grant revocation on the next `recover()` call.
            super::register_grant::unregister(home, &original.app)?;
            managed_manifest::flip(&root.join("current"), target)?;
        }
    } else {
        unlink(&root.join("current"))?;
        super::register_grant::unregister(home, &original.app)?;
    }
    managed_manifest::restore(&original.commands)?;
    if let Some(target) = &original.previous {
        managed_manifest::flip(&root.join("previous"), target)?;
    } else {
        unlink(&root.join("previous"))?;
    }
    if original.stage.parent() == Some(root.as_path()) {
        let _ = fs::remove_dir_all(&original.stage);
    }
    if let Some(orphan) = active_before.filter(|dir| {
        Some(dir) != original.current.as_ref()
            && Some(dir) != original.previous.as_ref()
            && dir.parent() == Some(versions_dir.as_path())
    }) {
        let _ = fs::remove_dir_all(orphan);
    }
    Ok(())
}

fn reconcile_prior_grant(
    home: &Path,
    app: &str,
    prior: Option<&ManagedReceipt>,
) -> Result<(), String> {
    if let Some(receipt) = prior.filter(|receipt| receipt.listing.access.is_some()) {
        super::register_grant::register(home, receipt)
    } else {
        super::register_grant::unregister(home, app)?;
        Ok(())
    }
}

fn unlink(path: &Path) -> Result<(), String> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(str_err(e)),
    }
}

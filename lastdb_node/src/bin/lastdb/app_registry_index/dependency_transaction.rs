//! Prepare exact signed sources, then activate a dependency plan with recovery.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use disk_format::dto_home::DependencyTransactionEntryFile as Original;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::managed::{self, ManagedAppReceiptFile, ReceiptExt};
use super::managed_manifest::{self, InstallPlan};
pub(crate) use super::managed_manifest_access::check_manifest;
use super::{str_err, AccessDiff, ListEntry, Resolution};

// The plan hash is SHA-256 over the canonical (RFC 8785, sorted keys) JSON of a
// `DependencyPlan` with no `plan_hash`. The owner approves that hash with
// `--accept-dependency-plan`, so these types must serialize to exactly the keys and values
// the approval was shown. Canonicalization sorts keys, so field order does not change the
// hash; the fields are still declared in sorted key order so the printed document lists keys
// in the same order as the hashed form.

/// The dependency plan an install or upgrade shows for approval.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DependencyPlan {
    pub changes: Vec<PlanChange>,
    pub excluded_apps: BTreeSet<String>,
    pub installed: BTreeMap<String, PlanInstalled>,
    /// The hash of the rest of the plan; absent only while the hash is computed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_hash: Option<String>,
    pub selected: Vec<PlanSelected>,
}

impl DependencyPlan {
    /// True when the plan installs or changes an app that no root selected.
    pub(crate) fn has_dependency_changes(&self) -> bool {
        self.changes.iter().any(|change| change.dependency)
    }
}

/// One app the plan installs or upgrades.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlanChange {
    pub access_diff: AccessDiff,
    pub app: String,
    pub channel: String,
    pub dependency: bool,
    pub from: Option<String>,
    pub inactive: bool,
    pub install: InstallPlan,
    pub listing: ListEntry,
    pub publisher: String,
    pub sha: String,
    pub to: String,
}

/// One signed listing the plan selected.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlanSelected {
    pub index_hash: String,
    pub listing: ListEntry,
    pub trust: String,
}

/// One installed app the plan was computed against.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlanInstalled {
    pub channel: String,
    pub consent_hash: String,
    pub inactive: bool,
    pub index_hash: String,
    pub listing: ListEntry,
    pub publisher: String,
    pub sha: String,
    pub trust: String,
    pub version: String,
}

pub(crate) struct Prepared {
    pub row: Resolution,
    pub inactive: bool,
    pub prior: Option<ManagedAppReceiptFile>,
    pub instructions: InstallPlan,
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
    prior: Option<ManagedAppReceiptFile>,
    accept_publisher: Option<&str>,
) -> Result<Prepared, String> {
    super::check_publisher(prior.as_ref(), &row, accept_publisher)?;
    if !row.trust.starts_with("pinned:") {
        return Err("managed activation requires the pinned registry key".into());
    }
    if row.entry.access.is_none() {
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
    // `Prepared` removes the stage directory on drop, but it holds the install plan, so
    // it exists only once the plan is loaded; until then a failure removes the stage here.
    let source = stage.join("source");
    fs::create_dir_all(&stage).map_err(str_err)?;
    let plan = super::managed_tarball::fetch_source(&source, &row)
        .and_then(|()| check_manifest(&source, &row.entry))
        .and_then(|()| InstallPlan::load(&source, &row.entry.app_id));
    let plan = match plan {
        Ok(plan) => plan,
        Err(error) => {
            let _ = fs::remove_dir_all(&stage);
            return Err(error);
        }
    };
    let mut prepared = Prepared {
        row,
        inactive,
        prior,
        instructions: plan,
        consent_needed: false,
        consent_hash: String::new(),
        stage,
        version,
    };
    let plan = &prepared.instructions;
    // A prepare step may build the command (for example dist/lastseek).
    // Validate its declared relative path now, and its resulting file after
    // the approved prepare steps in managed::stage_version.
    let hash = plan.consent_hash()?;
    prepared.consent_needed =
        prepared.prior.as_ref().is_none_or(|prior| {
            prior.consent_hash != hash
                || prior.inactive != inactive
                || super::access_widened(
                    prior.entry().access.as_ref(),
                    prepared.row.entry.access.as_ref(),
                    &prepared.row.entry.app_id,
                )
        }) || fs::read_to_string(root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE))
            .is_ok_and(|sha| sha.trim() == prepared.row.entry.sha);
    prepared.consent_hash = hash;
    Ok(prepared)
}

pub(crate) fn plan_document(
    prepared: &[Prepared],
    selected: &[Resolution],
    installed: &BTreeMap<String, ManagedAppReceiptFile>,
    roots: &BTreeSet<String>,
    excluded: &BTreeSet<String>,
) -> Result<(DependencyPlan, String), String> {
    let changes = prepared
        .iter()
        .map(|p| PlanChange {
            access_diff: super::access_diff(
                p.prior.as_ref().and_then(|r| r.entry().access).as_ref(),
                p.row.entry.access.as_ref(),
            ),
            app: p.row.entry.app_id.clone(),
            channel: p.row.entry.channel.clone(),
            dependency: !roots.contains(&p.row.entry.app_id),
            from: p.prior.as_ref().map(|r| r.version.clone()),
            inactive: p.inactive,
            install: p.instructions.clone(),
            listing: p.row.entry.clone(),
            publisher: p.row.entry.publisher_key.clone(),
            sha: p.row.entry.sha.clone(),
            to: p.row.entry.app_version.clone(),
        })
        .collect();
    let mut plan = DependencyPlan {
        changes,
        excluded_apps: excluded.clone(),
        installed: installed
            .iter()
            .map(|(app, r)| {
                let row = PlanInstalled {
                    channel: r.channel.clone(),
                    consent_hash: r.consent_hash.clone(),
                    inactive: r.inactive,
                    index_hash: index_hash(&r.index),
                    listing: r.entry(),
                    publisher: r.publisher.clone(),
                    sha: r.sha.clone(),
                    trust: r.trust.clone(),
                    version: r.version.clone(),
                };
                (app.clone(), row)
            })
            .collect(),
        plan_hash: None,
        selected: selected
            .iter()
            .map(|r| PlanSelected {
                index_hash: index_hash(&r.index),
                listing: r.entry.clone(),
                trust: r.trust.clone(),
            })
            .collect(),
    };
    let canonical = serde_json::to_value(&plan).map_err(str_err)?;
    let bytes = app_identity_crypto::canonicalize(&canonical).map_err(str_err)?;
    let hash = format!("{:x}", Sha256::digest(bytes));
    plan.plan_hash = Some(hash.clone());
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
) -> Result<Vec<ManagedAppReceiptFile>, String> {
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

fn activate_one(
    p: &Prepared,
    home: &Path,
    accept_install: bool,
) -> Result<ManagedAppReceiptFile, String> {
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
    prior: Option<&ManagedAppReceiptFile>,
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

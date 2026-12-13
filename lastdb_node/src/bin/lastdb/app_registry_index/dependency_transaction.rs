//! Prepare exact signed sources, then activate a dependency plan with recovery.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use disk_format::dto_home::DependencyTransactionEntryFile as Original;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub(crate) use super::dependency_recovery::recover;
use super::dependency_recovery::{journal_path, write_journal};
use super::managed::{self, ManagedAppReceiptFile, ReceiptExt};
use super::managed_manifest::{self, InstallPlan, InstallPlanExt as _};
pub(crate) use super::managed_manifest_access::check_manifest;
use super::{str_err, AccessDiff, ListEntry, Resolution};

/// The resolved plan, printed when the first install of an app the person
/// named needs `--accept-install`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DependencyPlan {
    pub changes: Vec<PlanChange>,
    pub excluded_apps: BTreeSet<String>,
    pub installed: BTreeMap<String, PlanInstalled>,
    pub selected: Vec<PlanSelected>,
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
    /// This exact release was rolled back after a failed check. It is held
    /// until a newer release or an explicit `--accept-install`.
    pub held_source: bool,
    install_hash: String,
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
        held_source: false,
        install_hash: String::new(),
        stage,
        version,
    };
    let plan = &prepared.instructions;
    // A prepare step may build the command (for example dist/lastseek).
    // Validate its declared relative path now, and its resulting file after
    // the approved prepare steps in managed::stage_version.
    let hash = plan.consent_hash()?;
    prepared.held_source =
        fs::read_to_string(root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE))
            .is_ok_and(|sha| sha.trim() == prepared.row.entry.sha);
    prepared.install_hash = hash;
    Ok(prepared)
}

/// The resolved plan, printed when the first install of an app the person
/// named needs `--accept-install`. Upgrades and dependencies never wait.
pub(crate) fn plan_document(
    prepared: &[Prepared],
    selected: &[Resolution],
    installed: &BTreeMap<String, ManagedAppReceiptFile>,
    dependencies: &BTreeSet<String>,
    excluded: &BTreeSet<String>,
) -> DependencyPlan {
    let changes = prepared
        .iter()
        .map(|p| PlanChange {
            access_diff: super::access_diff(
                p.prior.as_ref().and_then(|r| r.entry().access).as_ref(),
                p.row.entry.access.as_ref(),
            ),
            app: p.row.entry.app_id.clone(),
            channel: p.row.entry.channel.clone(),
            dependency: dependencies.contains(&p.row.entry.app_id),
            from: p.prior.as_ref().map(|r| r.version.clone()),
            inactive: p.inactive,
            install: p.instructions.clone(),
            listing: p.row.entry.clone(),
            publisher: p.row.entry.publisher_key.clone(),
            sha: p.row.entry.sha.clone(),
            to: p.row.entry.app_version.clone(),
        })
        .collect();
    DependencyPlan {
        changes,
        excluded_apps: excluded.clone(),
        installed: installed
            .iter()
            .map(|(app, r)| {
                let row = PlanInstalled {
                    channel: r.channel.clone(),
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
        selected: selected
            .iter()
            .map(|r| PlanSelected {
                index_hash: index_hash(&r.index),
                listing: r.entry.clone(),
                trust: r.trust.clone(),
            })
            .collect(),
    }
}

fn index_hash(index: &str) -> String {
    format!("{:x}", Sha256::digest(index.as_bytes()))
}

/// `accept_install` says, per app, whether its install steps may run: true
/// for every dependency and installed app, and for the first install of a
/// named app only after `--accept-install` or the interactive yes.
pub(crate) fn activate_all(
    prepared: &[Prepared],
    home: &Path,
    accept_install: &dyn Fn(&Prepared) -> bool,
) -> Result<Vec<ManagedAppReceiptFile>, String> {
    let originals = snapshot(prepared)?;
    write_journal(&originals)?;
    let mut installed = Vec::new();
    for p in prepared {
        match activate_one(p, home, accept_install(p)) {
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
            expected_install_hash: Some(&p.install_hash),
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

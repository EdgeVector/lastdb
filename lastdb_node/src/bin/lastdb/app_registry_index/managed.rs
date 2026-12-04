//! Registry-owned app trees, atomic activation, and retained rollback versions.

use std::collections::HashSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

pub use super::install_poll::install_poll;
use super::managed_manifest::{self, InstallPlan};
use super::managed_receipt_codec as receipt_codec;
pub(crate) use super::managed_receipt_codec::expected_receipt_index;
pub(super) use super::managed_receipt_codec::StageOptions;
use super::managed_steps::steps;
use super::{str_err, ListEntry, Resolution, RECEIPT_FILE};

#[derive(Debug, Clone)]
pub struct ManagedReceipt {
    pub app_id: String,
    pub sha: String,
    pub version: String,
    pub channel: String,
    pub index: String,
    pub trust: String,
    pub publisher: String,
    pub consent_hash: String,
    pub inactive: bool,
    pub installed_at: String,
    pub listing: ListEntry,
}

pub fn apps_root() -> Result<PathBuf, String> {
    let root = std::env::var_os("LASTDB_APPS_ROOT").map(PathBuf::from);
    let root = root.or_else(|| {
        std::env::var_os("HOME").map(|p| PathBuf::from(p).join(".local/share/lastdb-apps"))
    });
    root.ok_or_else(|| "HOME is required for managed apps".into())
}

pub fn app_root(app: &str) -> Result<PathBuf, String> {
    if !super::valid_app_id(app) {
        return Err("invalid app id".into());
    }
    Ok(apps_root()?.join(app))
}

pub fn receipt(version: &Path) -> Result<ManagedReceipt, String> {
    let raw = fs::read(version.join(RECEIPT_FILE)).map_err(str_err)?;
    let wire: disk_format::dto_home::ManagedAppReceiptFile =
        serde_json::from_slice(&raw).map_err(str_err)?;
    Ok(receipt_codec::from_disk(wire))
}

pub fn lock(root: &Path) -> Result<File, String> {
    fs::create_dir_all(root).map_err(str_err)?;
    let mut opts = File::options();
    opts.read(true).write(true).create(true).truncate(false);
    let file = opts
        .open(root.join(disk_format::layout::MANAGED_INSTALL_LOCK_FILE))
        .map_err(str_err)?;
    file.try_lock()
        .map_err(|e| format!("app install is locked: {e}"))?;
    Ok(file)
}

pub fn install(
    resolution: &Resolution,
    home: &Path,
    accept_install: bool,
    inactive: bool,
    accept_publisher: Option<&str>,
) -> Result<ManagedReceipt, String> {
    let entry = &resolution.entry;
    let root = app_root(&entry.app_id)?;
    let _lock = lock(&root)?;
    let cur = root.join("current");
    let prior = if cur.symlink_metadata().is_ok() {
        Some(receipt(&cur)?)
    } else {
        None
    };
    let rej = root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE);
    if !accept_install && fs::read_to_string(&rej).is_ok_and(|s| s.trim() == entry.sha) {
        if let Some(c) = &prior {
            verify_or_restore(&root, home, c)?;
        }
        return Err(
            "source held after rollback; a newer source or explicit install consent is required"
                .into(),
        );
    }
    super::check_publisher(prior.as_ref(), resolution, accept_publisher)?;
    if let Some(c) = prior.as_ref().filter(|r| {
        r.sha == entry.sha
            && r.channel == entry.channel
            && r.index == expected_receipt_index(resolution)
            && r.inactive == inactive
            && r.publisher == entry.publisher_key
    }) {
        // A person's `lastdb app install <app>` or `lastdb app upgrade <app>`
        // registers again, so a lost grant can be restored. The registry poll
        // is that same upgrade with LASTDB_APP_REGISTRY_POLL=1, and it walks
        // every app. An app already at the listed release is not registered
        // again. Activation and rollback register on their own path.
        if std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() != Ok("1") {
            super::register_grant::register(home, c)?;
        }
        verify_or_restore(&root, home, c)?;
        return Ok(c.clone());
    }
    let stage = root.join(format!("stage-{}", std::process::id()));
    if stage.exists() {
        return Err(format!(
            "retained install staging directory: {}",
            stage.display()
        ));
    }
    let ts = chrono::Utc::now().timestamp_micros();
    let version = root
        .join(disk_format::layout::MANAGED_VERSIONS_DIR)
        .join(format!("{}-{ts}", entry.sha));
    let opts = StageOptions {
        accept_install,
        inactive,
        expected_consent_hash: None,
    };
    let res = stage_version(resolution, &stage, home, prior.as_ref(), opts).and_then(|new| {
        fs::create_dir_all(root.join(disk_format::layout::MANAGED_VERSIONS_DIR))
            .map_err(str_err)?;
        fs::rename(&stage, &version).map_err(str_err)?;
        let act = activate(&root, &version, home, &new);
        if act.is_err()
            && fs::read_link(root.join("current")).ok().as_deref() != Some(version.as_path())
        {
            let _ = fs::remove_dir_all(&version);
        }
        prune(&root)?;
        act?;
        if rej.exists() {
            fs::remove_file(&rej).map_err(str_err)?;
        }
        Ok(new)
    });
    let _ = fs::remove_dir_all(&stage);
    res
}

pub(super) fn stage_version(
    resolution: &Resolution,
    stage: &Path,
    home: &Path,
    prior: Option<&ManagedReceipt>,
    opts: StageOptions<'_>,
) -> Result<ManagedReceipt, String> {
    let entry = &resolution.entry;
    if !resolution.trust.starts_with("pinned:") {
        return Err("managed activation requires the pinned registry key".into());
    }
    // A publisher cannot take an app out of its restriction with a later version.
    if prior.is_some_and(|r| r.listing.access.is_some()) && entry.access.is_none() {
        return Err(format!(
            "app '{}' runs restricted; a version that declares no LastDB access is refused",
            entry.app_id
        ));
    }
    if let Some(access) = &entry.access {
        let unknown = app_identity_crypto::unknown_extensions(access);
        if !unknown.is_empty() {
            return Err(format!(
                "app '{}' names app API extensions this node does not have: {}",
                entry.app_id,
                unknown.join(", ")
            ));
        }
    }
    fs::create_dir_all(stage).map_err(|e| {
        format!(
            "failed to create install directory {}: {e}",
            stage.display()
        )
    })?;
    let source = stage.join("source");
    if source.exists() {
        managed_manifest::verify_git_source(&source, &entry.sha)?;
    } else {
        managed_manifest::clone_source(&source, entry)?;
    }
    let plan = InstallPlan::load(&source, &entry.app_id)?;
    let hash = plan.consent_hash()?;
    if opts
        .expected_consent_hash
        .is_some_and(|expected| expected != hash)
    {
        return Err("install manifest changed since plan approval".into());
    }
    if prior.is_none_or(|r| r.consent_hash != hash || r.inactive != opts.inactive)
        && !opts.accept_install
    {
        // The background updater never accepts an install, so it names the app once
        // instead of printing the whole plan on every pass.
        if super::managed_steps::registry_poll() {
            eprintln!(
                "Install consent needed for {} (publisher {}); review it with 'lastdb app upgrade {}'",
                entry.app_id, entry.publisher_key, entry.app_id
            );
        } else {
            let pretty = serde_json::to_string_pretty(&plan).map_err(str_err)?;
            eprintln!(
                "Install consent for {} (publisher {}): {pretty}",
                entry.app_id, entry.publisher_key
            );
        }
        return Err("review install instructions and repeat with --accept-install".into());
    }
    for app in &plan.requires {
        if !app_root(app)?.join("current").exists() {
            return Err(format!("install required app '{app}' first"));
        }
    }
    let restricted = entry.access.is_some();
    steps(&source, home, &entry.app_id, &plan.prepare, restricted)?;
    if InstallPlan::load(&source, &entry.app_id)?.consent_hash()? != hash {
        return Err("install manifest changed during prepare".into());
    }
    managed_manifest::validate_sources(&source, &plan)?;
    // A restricted app is probed after activation places its schemas.
    if entry.access.is_none() && !opts.inactive {
        steps(&source, home, &entry.app_id, &plan.probe, restricted)?;
    }
    let receipt_index = receipt_codec::persist_receipt_index(resolution)?;
    let new = ManagedReceipt {
        app_id: entry.app_id.clone(),
        sha: entry.sha.clone(),
        version: entry.app_version.clone(),
        channel: entry.channel.clone(),
        index: receipt_index,
        trust: resolution.trust.clone(),
        publisher: entry.publisher_key.clone(),
        consent_hash: hash,
        inactive: opts.inactive,
        installed_at: chrono::Utc::now().to_rfc3339(),
        listing: entry.clone(),
    };
    let raw = serde_json::to_vec_pretty(&receipt_codec::to_disk(&new)).map_err(str_err)?;
    fs::write(stage.join(RECEIPT_FILE), raw).map_err(str_err)?;
    Ok(new)
}

pub fn verify(
    root: &Path,
    active_home: Option<&Path>,
    current: &ManagedReceipt,
) -> Result<(), String> {
    let src = root.join("current/source");
    let plan = InstallPlan::load(&src, &current.app_id)?;
    if plan.consent_hash()? != current.consent_hash {
        return Err("install manifest changed since consent".into());
    }
    managed_manifest::verify(root, &plan, current.listing.access.is_some())?;
    managed_manifest::verify_git_source(&src, &current.sha)?;
    if let Some(home) = active_home.filter(|_| !current.inactive) {
        let restricted = current.listing.access.is_some();
        steps(&src, home, &current.app_id, &plan.probe, restricted)?;
    }
    Ok(())
}

pub fn verify_or_restore(root: &Path, home: &Path, current: &ManagedReceipt) -> Result<(), String> {
    if let Err(error) = verify(root, Some(home), current) {
        restore_previous(root, home)?;
        fs::write(
            root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE),
            &current.sha,
        )
        .map_err(str_err)?;
        return Err(format!("current app failed its health check; restored previous version and held source: {error}"));
    }
    Ok(())
}

pub(super) fn apply_links(
    root: &Path,
    home: &Path,
    r: &ManagedReceipt,
    p: &InstallPlan,
    owned: &HashSet<String>,
) -> Result<(), String> {
    managed_manifest::install(root, p, r.listing.access.is_some(), owned)?;
    if !r.inactive {
        steps(
            &root.join("current/source"),
            home,
            &r.app_id,
            &p.post_install,
            r.listing.access.is_some(),
        )?;
    }
    Ok(())
}

pub(super) fn activate(
    root: &Path,
    version: &Path,
    home: &Path,
    new: &ManagedReceipt,
) -> Result<(), String> {
    let old = fs::read_link(root.join("current")).ok();
    let old_restricted = old
        .as_deref()
        .and_then(|p| receipt(p).ok())
        .is_some_and(|r| r.listing.access.is_some());
    let plan = InstallPlan::load(&version.join("source"), &new.app_id)?;
    let owned = super::command_names::owned_commands(root, &new.app_id)?;
    super::command_names::ensure_available(root, &new.app_id, &plan, &owned)?;
    let snap = managed_manifest::snapshot(&plan)?;
    managed_manifest::flip(&root.join("current"), version)?;
    let declared = if let Some(access) = &new.listing.access {
        super::place_schemas::place(&version.join("source"), &new.app_id, home, access)
    } else {
        Ok(())
    };
    if let Err(error) = declared
        .and_then(|()| apply_links(root, home, new, &plan, &owned))
        .and_then(|()| super::register_grant::register(home, new))
        .and_then(|()| verify(root, Some(home), new))
        .and_then(
            |()| match old.as_deref().filter(|target| *target != version) {
                Some(target) => managed_manifest::flip(&root.join("previous"), target),
                None => Ok(()),
            },
        )
    {
        super::register_grant::undo_activation(
            root,
            home,
            &new.app_id,
            old.as_deref(),
            &owned,
            &snap,
        )?;
        return Err(format!(
            "activation failed; restored prior version: {error}"
        ));
    }
    if old_restricted && new.listing.access.is_none() {
        let _ = super::register_grant::unregister(home, &new.app_id);
    }
    Ok(())
}

pub fn rollback(app: &str, home: &Path) -> Result<ManagedReceipt, String> {
    let _set_lock = super::dependency_state::lock()?;
    super::dependency_transaction::recover(home)?;
    let root = app_root(app)?;
    let _lock = lock(&root)?;
    let rejected = receipt(&root.join("current"))?;
    let restored = restore_previous(&root, home)?;
    fs::write(
        root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE),
        rejected.sha,
    )
    .map_err(str_err)?;
    Ok(restored)
}

fn restore_previous(root: &Path, home: &Path) -> Result<ManagedReceipt, String> {
    let target = fs::canonicalize(root.join("previous")).map_err(str_err)?;
    let versions_dir =
        fs::canonicalize(root.join(disk_format::layout::MANAGED_VERSIONS_DIR)).map_err(str_err)?;
    if !target.starts_with(versions_dir) {
        return Err("rollback target is outside app versions".into());
    }
    let prior = receipt(&target)?;
    super::dependency_state::check_change(&prior.app_id, Some(&prior.listing))?;
    if fs::read_to_string(root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE))
        .is_ok_and(|s| s.trim() == prior.sha)
    {
        return Err(
            "previous source is held after rollback; explicit install consent is required".into(),
        );
    }
    let (_, _, api, outbox, min_api) = super::running_node(home)?;
    if !(min_api..=api).contains(&prior.listing.api_version)
        || prior
            .listing
            .outbox_format_version
            .is_some_and(|v| v != outbox)
    {
        return Err(
            "previous app does not match the running node app API; install the app again from the registry"
                .into(),
        );
    }
    let source = target.join("source");
    let plan = InstallPlan::load(&source, &prior.app_id)?;
    let restricted = prior.listing.access.is_some();
    // A restricted app is probed by `activate` -> `verify` after its prior schemas
    // and grant are restored, matching `stage`.
    if !restricted && !prior.inactive {
        steps(&source, home, &prior.app_id, &plan.probe, restricted)?;
    }
    activate(root, &target, home, &prior)?;
    Ok(prior)
}

pub(super) use super::managed_manifest::prune;

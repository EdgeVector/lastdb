//! Registry-owned app trees, atomic activation, and retained rollback versions.

use std::collections::HashSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

pub use super::install_poll::install_poll;
pub(crate) use super::install_poll::trim_poll_logs;
use super::managed_manifest::{self, InstallPlan};
use super::managed_receipt_codec as receipt_codec;
pub(super) use super::managed_receipt_codec::StageOptions;
pub(crate) use super::managed_receipt_codec::{expected_receipt_index, same_installed_state};
use super::managed_steps::{print_install_consent, steps, steps_quiet, StepPhase};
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
        expected_install_hash: None,
        allow_local_checkout: false,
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

fn validate_stage_preconditions(
    resolution: &Resolution,
    prior: Option<&ManagedReceipt>,
    allow_local_checkout: bool,
) -> Result<(), String> {
    let entry = &resolution.entry;
    let local_allowed = allow_local_checkout
        && resolution.trust == "local-checkout"
        && resolution.index.starts_with("file://");
    if !resolution.trust.starts_with("pinned:") && !local_allowed {
        return Err("managed activation requires the pinned registry key".into());
    }
    let allow_legacy_no_access =
        !allow_local_checkout && prior.is_some_and(|p| p.listing.access.is_none());
    if let Some(access) = &entry.access {
        let unknown = app_identity_crypto::unknown_extensions(access);
        if !unknown.is_empty() {
            return Err(format!(
                "app '{}' names app API extensions this node does not have: {}",
                entry.app_id,
                unknown.join(", ")
            ));
        }
    } else if !allow_legacy_no_access {
        return Err(format!(
            "app '{}' declares no LastDB access; every app listing must declare `access`",
            entry.app_id
        ));
    }
    Ok(())
}

pub(super) fn stage_version(
    resolution: &Resolution,
    stage: &Path,
    home: &Path,
    prior: Option<&ManagedReceipt>,
    opts: StageOptions<'_>,
) -> Result<ManagedReceipt, String> {
    validate_stage_preconditions(resolution, prior, opts.allow_local_checkout)?;
    let entry = &resolution.entry;
    fs::create_dir_all(stage).map_err(|e| {
        format!(
            "failed to create install directory {}: {e}",
            stage.display()
        )
    })?;
    let source = stage.join("source");
    if source.exists() {
        super::managed_tarball::verify_source(&source, &entry.sha)?;
    } else {
        super::managed_tarball::fetch_source(&source, resolution)?;
    }
    if !opts.allow_local_checkout {
        super::managed_manifest_access::check_manifest(&source, entry)?;
    }
    let plan = InstallPlan::load(&source, &entry.app_id)?;
    let hash = plan.consent_hash()?;
    if opts
        .expected_install_hash
        .is_some_and(|expected| expected != hash)
    {
        return Err("install manifest changed since the plan was resolved".into());
    }
    if prior.is_none_or(|r| {
        r.consent_hash != hash
            || r.inactive != opts.inactive
            || super::access_widened(
                r.listing.access.as_ref(),
                entry.access.as_ref(),
                &entry.app_id,
            )
    }) && !opts.accept_install
    {
        print_install_consent(
            &plan,
            &entry.app_id,
            &entry.publisher_key,
            entry.access.as_ref(),
        )?;
        return Err("review install instructions and repeat with --accept-install".into());
    }
    for app in &plan.requires {
        if !app_root(app)?.join("current").exists() {
            return Err(format!("install required app '{app}' first"));
        }
    }
    steps(
        &source,
        home,
        &entry.app_id,
        &plan.prepare,
        StepPhase::Prepare,
    )?;
    if !opts.allow_local_checkout {
        super::managed_manifest_access::check_manifest(&source, entry)?;
    }
    if InstallPlan::load(&source, &entry.app_id)?.consent_hash()? != hash {
        return Err("install manifest changed during prepare".into());
    }
    managed_manifest::validate_sources(&source, &plan)?;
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
    super::skill_exports::stage(stage, &new);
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
    let verify_links =
        !(current.inactive && super::managed_recovery::is_rejected_source(root, &current.sha));
    managed_manifest::verify(root, &plan, current.listing.access.is_some(), verify_links)?;
    super::managed_tarball::verify_source(&src, &current.sha)?;
    if let Some(home) = active_home.filter(|_| !current.inactive) {
        steps_quiet(
            &src,
            home,
            &current.app_id,
            &plan.probe,
            StepPhase::Registered,
        )?;
    }
    Ok(())
}

pub fn verify_or_restore(root: &Path, home: &Path, current: &ManagedReceipt) -> Result<(), String> {
    if let Err(error) = verify(root, Some(home), current) {
        super::managed_recovery::restore_previous(root, home)?;
        fs::write(
            root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE),
            &current.sha,
        )
        .map_err(str_err)?;
        return Err(format!(
            "current app failed its health check; restored previous version and held source: {error}"
        ));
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
            StepPhase::Registered,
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
    if new.listing.access.is_none() && old.is_none() {
        return Err(format!(
            "app '{}' declares no LastDB access; activation refused",
            new.app_id
        ));
    }
    let old_restricted = old
        .as_deref()
        .and_then(|p| receipt(p).ok())
        .is_some_and(|r| r.listing.access.is_some());
    let plan = InstallPlan::load(&version.join("source"), &new.app_id)?;
    let owned = super::command_names::owned_commands(root, &new.app_id)?;
    super::command_names::ensure_available(root, &new.app_id, &plan, &owned)?;
    let snap = managed_manifest::snapshot(&plan)?;
    managed_manifest::flip(&root.join("current"), version)?;
    let declared = new.listing.access.as_ref().map_or(Ok(()), |access| {
        super::place_schemas::place(&version.join("source"), &new.app_id, home, access)
    });
    if let Err(error) = declared
        .and_then(|()| super::register_grant::sync_grant(home, new, old_restricted))
        .and_then(|()| apply_links(root, home, new, &plan, &owned))
        .and_then(|()| verify(root, Some(home), new))
        .and_then(
            |()| match old.as_deref().filter(|target| *target != version) {
                Some(target) => managed_manifest::flip(&root.join("previous"), target),
                None => Ok(()),
            },
        )
    {
        if let Err(undo_error) = super::register_grant::undo_activation(
            root,
            home,
            &new.app_id,
            old.as_deref(),
            &owned,
            &snap,
        ) {
            return Err(format!(
                "activation failed ({error}); rollback failed ({undo_error})"
            ));
        }
        return Err(format!(
            "activation failed; restored prior version: {error}"
        ));
    }
    Ok(())
}

pub(crate) use super::managed_recovery::{
    deactivate_dependent, deactivate_revoked, is_rejected_source, prune, record_rejected_source,
    rollback, rollback_if_safe,
};

//! Pre-publish local checkout staging, tree hashing, and managed installation.

use std::fs;
use std::io::{self, IsTerminal as _, Write as _};
use std::path::Path;

#[path = "local_checkout_scan.rs"]
mod scan;

use super::managed::{self, ManagedAppReceiptFile, ReceiptExt};
use super::managed_manifest::InstallPlan;
use super::managed_receipt_codec::StageOptions;
use super::managed_tarball;
use super::{str_err, Resolution};

/// Compute `(source_url, sha_40hex, tree_sha256)` for a canonicalized local checkout directory.
pub(crate) fn checkout_identity(checkout_dir: &Path) -> Result<(String, String, String), String> {
    let entries = scan::scan_checkout(checkout_dir)?;
    let serialized = serde_json::to_vec(&entries).map_err(str_err)?;
    let tree_sha256 = fold_db::hex::sha256_hex(&serialized);
    let source = git_origin_url(checkout_dir)
        .unwrap_or_else(|| format!("file://{}", checkout_dir.display()));
    let sha = clean_git_head(checkout_dir).unwrap_or_else(|| tree_sha256[..40].to_owned());
    Ok((source, sha, tree_sha256))
}

/// Options for staging and activating a local checkout install.
#[derive(Clone, Copy)]
pub(crate) struct CheckoutInstallOpts {
    pub(crate) accept_install: bool,
    pub(crate) inactive: bool,
    pub(crate) json: bool,
}

/// Install a local unlisted checkout through the full managed activation pipeline.
pub(crate) fn install(
    resolution: &Resolution,
    checkout_dir: &Path,
    tree_sha256: &str,
    home: &Path,
    opts: CheckoutInstallOpts,
) -> Result<ManagedAppReceiptFile, String> {
    if resolution.trust != "local-checkout" || !resolution.index.starts_with("file://") {
        return Err(
            "local checkout install requires local-checkout trust and file:// index".into(),
        );
    }
    let entry = &resolution.entry;
    let _set_lock = super::dependency_state::lock()?;
    super::dependency_transaction::recover(home)?;
    super::dependency_state::check_change(&entry.app_id, Some(entry))?;

    let root = managed::app_root(&entry.app_id)?;
    let _lock = managed::lock(&root)?;
    let cur = root.join("current");
    let prior = if cur.symlink_metadata().is_ok() {
        Some(managed::receipt(&cur)?)
    } else {
        None
    };
    let rej = root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE);
    if !opts.accept_install && fs::read_to_string(&rej).is_ok_and(|s| s.trim() == entry.sha) {
        if let Some(c) = &prior {
            managed::verify_or_restore(&root, home, c)?;
        }
        return Err(
            "source held after rollback; a newer source or explicit install consent is required"
                .into(),
        );
    }
    if let Some(c) = prior.as_ref().filter(|r| {
        r.trust == "local-checkout"
            && r.sha == entry.sha
            && r.channel == entry.channel
            && r.index == managed::expected_receipt_index(resolution)
            && r.inactive == opts.inactive
            && r.entry().app_version == entry.app_version
            && r.entry().access == entry.access
            && r.entry().dependencies == entry.dependencies
            && managed_tarball::read_tarball_sha256(&cur).as_deref() == Some(tree_sha256)
    }) {
        if std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() != Ok("1") {
            super::register_grant::register(home, c)?;
        }
        managed::verify_or_restore(&root, home, c)?;
        return Ok(c.clone());
    }
    stage_and_activate(
        resolution,
        checkout_dir,
        tree_sha256,
        home,
        &root,
        prior.as_ref(),
        opts,
    )
}

fn stage_and_activate(
    resolution: &Resolution,
    checkout_dir: &Path,
    tree_sha256: &str,
    home: &Path,
    root: &Path,
    prior: Option<&ManagedAppReceiptFile>,
    opts: CheckoutInstallOpts,
) -> Result<ManagedAppReceiptFile, String> {
    let entry = &resolution.entry;
    let rej = root.join(disk_format::layout::MANAGED_REJECTED_SOURCE_FILE);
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
    let res = (|| -> Result<ManagedAppReceiptFile, String> {
        fs::create_dir_all(&stage).map_err(str_err)?;
        scan::stage_checkout_tree(checkout_dir, &stage, &entry.sha, tree_sha256)?;
        let accepted = resolve_consent(
            &stage,
            entry,
            prior,
            opts.accept_install,
            opts.inactive,
            opts.json,
        )?;
        let stage_opts = StageOptions {
            accept_install: accepted,
            inactive: opts.inactive,
            expected_consent_hash: None,
            allow_local_checkout: true,
        };
        let new = managed::stage_version(resolution, &stage, home, prior, stage_opts)?;
        fs::create_dir_all(root.join(disk_format::layout::MANAGED_VERSIONS_DIR))
            .map_err(str_err)?;
        fs::rename(&stage, &version).map_err(str_err)?;
        let act = managed::activate(root, &version, home, &new);
        if act.is_err()
            && fs::read_link(root.join("current")).ok().as_deref() != Some(version.as_path())
        {
            let _ = fs::remove_dir_all(&version);
        }
        managed::prune(root)?;
        act?;
        if rej.exists() {
            fs::remove_file(&rej).map_err(str_err)?;
        }
        Ok(new)
    })();
    let _ = fs::remove_dir_all(&stage);
    res
}

fn resolve_consent(
    stage: &Path,
    entry: &super::ListEntry,
    prior: Option<&ManagedAppReceiptFile>,
    accept_install: bool,
    inactive: bool,
    json: bool,
) -> Result<bool, String> {
    if accept_install {
        return Ok(true);
    }
    let plan = InstallPlan::load(&stage.join("source"), &entry.app_id)?;
    let hash = plan.consent_hash()?;
    let needs = prior.is_none_or(|r| {
        r.consent_hash != hash
            || r.inactive != inactive
            || super::access_widened(
                r.entry().access.as_ref(),
                entry.access.as_ref(),
                &entry.app_id,
            )
    });
    if !needs {
        return Ok(false);
    }
    let polling = std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1");
    if json || polling || !io::stdin().is_terminal() || !io::stderr().is_terminal() {
        return Ok(false);
    }
    let pretty = super::managed_steps::consent_summary_pretty(&plan, entry.access.as_ref())?;
    eprintln!(
        "Install consent for {} ({}, local checkout {}): {pretty}",
        entry.app_id, entry.app_version, entry.sha
    );
    eprint!("Install this local checkout with these instructions? [y/N] ");
    io::stderr().flush().map_err(str_err)?;
    let mut answer = String::new();
    io::stdin().read_line(&mut answer).map_err(str_err)?;
    if matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
        Ok(true)
    } else {
        Err("installation declined; nothing was changed".into())
    }
}

fn git_ok(dir: &Path, args: &[&str]) -> Option<String> {
    let out = super::reserved::safe_git_command()
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn git_origin_url(dir: &Path) -> Option<String> {
    git_ok(dir, &["remote", "get-url", "origin"]).filter(|s| !s.is_empty())
}

fn clean_git_head(dir: &Path) -> Option<String> {
    let status = git_ok(dir, &["status", "--porcelain"])?;
    if !status.is_empty() {
        return None;
    }
    let head = git_ok(dir, &["rev-parse", "HEAD"])?;
    let lower = head.to_ascii_lowercase();
    (lower.len() == 40 && lower.bytes().all(|b| b.is_ascii_hexdigit())).then_some(lower)
}

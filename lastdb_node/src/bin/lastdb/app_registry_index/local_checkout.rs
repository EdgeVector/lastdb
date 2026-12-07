//! Pre-publish local checkout staging, tree hashing, and managed installation.

use std::fs;
use std::io::{self, IsTerminal as _, Write as _};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

use super::managed::{self, ManagedReceipt};
use super::managed_manifest::InstallPlan;
use super::managed_receipt_codec::StageOptions;
use super::managed_tarball;
use super::managed_tarball_extract::{
    EntryKind, TarballManifestEntry, MAX_TAR_MEMBERS, MAX_TAR_UNCOMPRESSED_BYTES,
};
use super::managed_tarball_symlinks::{validate_symlink_target_syntax, verify_archive_symlinks};
use super::{str_err, Resolution};

const SKIP_DIRS_ANYWHERE: &[&str] = &[".git", "node_modules"];

struct ScanState {
    entries: Vec<TarballManifestEntry>,
    total_bytes: usize,
    has_manifest: bool,
}

/// Compute `(source_url, sha_40hex, tree_sha256)` for a canonicalized local checkout directory.
pub(crate) fn checkout_identity(checkout_dir: &Path) -> Result<(String, String, String), String> {
    let entries = scan_checkout(checkout_dir)?;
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
) -> Result<ManagedReceipt, String> {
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
            && r.listing.app_version == entry.app_version
            && r.listing.access == entry.access
            && r.listing.dependencies == entry.dependencies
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
    prior: Option<&ManagedReceipt>,
    opts: CheckoutInstallOpts,
) -> Result<ManagedReceipt, String> {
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
    let res = (|| -> Result<ManagedReceipt, String> {
        fs::create_dir_all(&stage).map_err(str_err)?;
        stage_checkout_tree(checkout_dir, &stage, &entry.sha, tree_sha256)?;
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
    prior: Option<&ManagedReceipt>,
    accept_install: bool,
    inactive: bool,
    json: bool,
) -> Result<bool, String> {
    if accept_install {
        return Ok(true);
    }
    let plan = InstallPlan::load(&stage.join("source"), &entry.app_id)?;
    let hash = plan.consent_hash()?;
    let needs = prior.is_none_or(|r| r.consent_hash != hash || r.inactive != inactive);
    if !needs {
        return Ok(false);
    }
    let polling = std::env::var("LASTDB_APP_REGISTRY_POLL").as_deref() == Ok("1");
    if json || polling || !io::stdin().is_terminal() || !io::stderr().is_terminal() {
        return Ok(false);
    }
    let pretty = serde_json::to_string_pretty(&plan).map_err(str_err)?;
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

fn scan_checkout(checkout_dir: &Path) -> Result<Vec<TarballManifestEntry>, String> {
    let mut state = ScanState {
        entries: Vec::new(),
        total_bytes: 0,
        has_manifest: false,
    };
    walk_dir(checkout_dir, checkout_dir, &mut state, None)?;
    if !state.has_manifest {
        return Err("checkout must contain a regular lastdb-app.json at root".into());
    }
    let canon = fs::canonicalize(checkout_dir).map_err(str_err)?;
    verify_archive_symlinks(&state.entries, Some(&canon))?;
    Ok(state.entries)
}

fn stage_checkout_tree(
    checkout_dir: &Path,
    stage: &Path,
    sha: &str,
    expected_tree_sha256: &str,
) -> Result<(), String> {
    let dest = stage.join("source");
    fs::create_dir_all(&dest).map_err(str_err)?;
    let mut state = ScanState {
        entries: Vec::new(),
        total_bytes: 0,
        has_manifest: false,
    };
    walk_dir(checkout_dir, checkout_dir, &mut state, Some(&dest))?;
    if !state.has_manifest {
        return Err("checkout must contain a regular lastdb-app.json at root".into());
    }
    let canon = fs::canonicalize(&dest).map_err(str_err)?;
    verify_archive_symlinks(&state.entries, Some(&canon))?;
    let serialized = serde_json::to_vec(&state.entries).map_err(str_err)?;
    let actual_tree_sha256 = fold_db::hex::sha256_hex(&serialized);
    if actual_tree_sha256 != expected_tree_sha256 {
        return Err("checkout contents changed during staging; retry install".into());
    }
    managed_tarball::write_manifest(stage, sha, &actual_tree_sha256, state.entries)?;
    // Same as a registry tarball: prepare scripts call `git rev-parse HEAD`.
    managed_tarball::write_tarball_head_stub(&dest, sha)
}

fn should_skip(rel_parts: &[&str], name: &str) -> bool {
    SKIP_DIRS_ANYWHERE.contains(&name) || (rel_parts.is_empty() && name == "target")
}

fn walk_dir(
    root: &Path,
    cur: &Path,
    state: &mut ScanState,
    dest_root: Option<&Path>,
) -> Result<(), String> {
    let mut children: Vec<_> = fs::read_dir(cur)
        .map_err(str_err)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(str_err)?;
    children.sort_by_key(fs::DirEntry::file_name);
    let rel_dir = cur.strip_prefix(root).map_err(str_err)?;
    let rel_parts: Vec<&str> = rel_dir.iter().filter_map(std::ffi::OsStr::to_str).collect();
    for child in children {
        let name = child
            .file_name()
            .into_string()
            .map_err(|_| "checkout contains a non-UTF-8 path".to_owned())?;
        if should_skip(&rel_parts, &name) {
            continue;
        }
        let path = child.path();
        let meta = fs::symlink_metadata(&path).map_err(str_err)?;
        let rel = if rel_dir.as_os_str().is_empty() {
            name.clone()
        } else {
            format!("{}/{name}", rel_parts.join("/"))
        };
        record_entry(root, &path, &rel, &meta, state, dest_root)?;
    }
    Ok(())
}

fn record_entry(
    root: &Path,
    path: &Path,
    rel: &str,
    meta: &fs::Metadata,
    state: &mut ScanState,
    dest_root: Option<&Path>,
) -> Result<(), String> {
    if state.entries.len() >= MAX_TAR_MEMBERS {
        return Err(format!("checkout exceeds {MAX_TAR_MEMBERS} member limit"));
    }
    if meta.file_type().is_symlink() {
        let target = fs::read_link(path).map_err(str_err)?;
        let target_str = target
            .to_str()
            .ok_or("checkout symlink target is not UTF-8")?;
        validate_symlink_target_syntax(rel, target_str)?;
        if let Some(dest) = dest_root {
            #[cfg(unix)]
            std::os::unix::fs::symlink(target_str, dest.join(rel)).map_err(str_err)?;
            #[cfg(not(unix))]
            return Err("managed app installs require a Unix host".into());
        }
        state.entries.push(TarballManifestEntry {
            path: rel.to_owned(),
            kind: EntryKind::Symlink,
            sha256: None,
            target: Some(target_str.to_owned()),
            executable: false,
        });
        return Ok(());
    }
    if meta.is_dir() {
        if let Some(dest) = dest_root {
            fs::create_dir_all(dest.join(rel)).map_err(str_err)?;
        }
        state.entries.push(TarballManifestEntry {
            path: rel.to_owned(),
            kind: EntryKind::Dir,
            sha256: None,
            target: None,
            executable: false,
        });
        return walk_dir(root, path, state, dest_root);
    }
    if !meta.is_file() {
        return Err(format!("checkout contains an unsupported entry: {rel}"));
    }
    let bytes = fs::read(path).map_err(str_err)?;
    state.total_bytes = state
        .total_bytes
        .checked_add(bytes.len())
        .ok_or("checkout size overflow")?;
    if state.total_bytes > MAX_TAR_UNCOMPRESSED_BYTES {
        return Err("checkout source size exceeds 32 MiB limit".into());
    }
    #[cfg(unix)]
    let executable = (meta.permissions().mode() & 0o111) != 0;
    #[cfg(not(unix))]
    let executable = false;
    if let Some(dest) = dest_root {
        let out = dest.join(rel);
        fs::write(&out, &bytes).map_err(str_err)?;
        #[cfg(unix)]
        {
            let perm = if executable { 0o755 } else { 0o644 };
            fs::set_permissions(&out, fs::Permissions::from_mode(perm)).map_err(str_err)?;
        }
    }
    if rel == "lastdb-app.json" {
        state.has_manifest = true;
    }
    state.entries.push(TarballManifestEntry {
        path: rel.to_owned(),
        kind: EntryKind::File,
        sha256: Some(fold_db::hex::sha256_hex(&bytes)),
        target: None,
        executable,
    });
    Ok(())
}

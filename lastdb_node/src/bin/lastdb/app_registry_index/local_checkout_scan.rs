//! Local checkout tree scanning and staging helpers.

use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

use super::super::managed_tarball;
use super::super::managed_tarball_extract::{
    EntryKind, TarballManifestEntry, MAX_TAR_MEMBERS, MAX_TAR_UNCOMPRESSED_BYTES,
};
use super::super::managed_tarball_symlinks::{
    validate_symlink_target_syntax, verify_archive_symlinks,
};
use super::super::str_err;

struct ScanState {
    entries: Vec<TarballManifestEntry>,
    total_bytes: usize,
    has_manifest: bool,
}

pub(super) fn scan_checkout(checkout_dir: &Path) -> Result<Vec<TarballManifestEntry>, String> {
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

pub(super) fn stage_checkout_tree(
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
    name.eq_ignore_ascii_case(".git")
        || name == "node_modules"
        || (rel_parts.is_empty() && name == "target")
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
            blob_id: None,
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
            blob_id: None,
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
        blob_id: Some(fold_db::hex::sha256_hex(&bytes)),
        target: None,
        executable,
    });
    Ok(())
}

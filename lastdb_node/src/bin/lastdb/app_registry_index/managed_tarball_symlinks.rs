//! Archive-wide symlink resolution and root-confinement checks for managed app sources.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use super::managed_tarball_extract::{EntryKind, TarballManifestEntry};

const MAX_SYMLINK_HOPS: usize = 32;

pub(super) fn validate_symlink_target_syntax(rel_path: &str, target: &str) -> Result<(), String> {
    if target.is_empty() || target.contains('\0') || target.starts_with('/') {
        return Err(format!(
            "tarball symlink '{rel_path}' has an invalid target"
        ));
    }
    Ok(())
}

pub(super) fn verify_archive_symlinks(
    entries: &[TarballManifestEntry],
    canon_root: Option<&Path>,
) -> Result<(), String> {
    let mut table: BTreeMap<String, (&EntryKind, Option<&str>)> = BTreeMap::new();
    for entry in entries {
        validate_entry_path(&entry.path)?;
        let key = entry.path.to_ascii_lowercase();
        if table
            .insert(key, (&entry.kind, entry.target.as_deref()))
            .is_some()
        {
            return Err(format!(
                "tarball contains duplicate or case-colliding path '{}'",
                entry.path
            ));
        }
    }
    for entry in entries {
        verify_parent_chain(&entry.path, &table)?;
    }
    for entry in entries {
        if entry.kind != EntryKind::Symlink {
            continue;
        }
        let target = entry
            .target
            .as_deref()
            .ok_or_else(|| format!("tarball symlink '{}' is missing target", entry.path))?;
        validate_symlink_target_syntax(&entry.path, target)?;
        resolve_symlink_in_table(&entry.path, target, &table)?;
        if let Some(canon) = canon_root {
            verify_symlink_on_disk(canon, &entry.path)?;
        }
    }
    Ok(())
}

fn validate_entry_path(rel_path: &str) -> Result<(), String> {
    if rel_path.is_empty() || rel_path.contains('\0') || rel_path.starts_with('/') {
        return Err("tarball contains an invalid or absolute path".into());
    }
    if rel_path
        .split('/')
        .any(|p| p.is_empty() || p == "." || p == ".." || p.eq_ignore_ascii_case(".git"))
    {
        return Err(format!("tarball contains a forbidden path '{rel_path}'"));
    }
    Ok(())
}

fn verify_parent_chain(
    rel_path: &str,
    table: &BTreeMap<String, (&EntryKind, Option<&str>)>,
) -> Result<(), String> {
    for (idx, ch) in rel_path.char_indices() {
        if ch != '/' {
            continue;
        }
        let ancestor = &rel_path[..idx];
        let key = ancestor.to_ascii_lowercase();
        if let Some((kind, _)) = table.get(&key) {
            if **kind != EntryKind::Dir {
                return Err(format!(
                    "tarball path '{rel_path}' traverses non-directory '{ancestor}'"
                ));
            }
        }
    }
    Ok(())
}

fn resolve_symlink_in_table(
    rel_path: &str,
    target: &str,
    table: &BTreeMap<String, (&EntryKind, Option<&str>)>,
) -> Result<String, String> {
    let mut cur: Vec<String> = match rel_path.rsplit_once('/') {
        Some((parent, _)) => parent.split('/').map(str::to_owned).collect(),
        None => Vec::new(),
    };
    let mut pending: Vec<String> = target.split('/').rev().map(str::to_owned).collect();
    let mut hops = 0usize;

    while let Some(seg) = pending.pop() {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg == ".." {
            if cur.pop().is_none() {
                return Err(format!("tarball symlink '{rel_path}' escapes archive root"));
            }
            continue;
        }
        if seg.eq_ignore_ascii_case(".git") {
            return Err(format!("tarball symlink '{rel_path}' traverses .git"));
        }
        cur.push(seg);
        let candidate = cur.join("/");
        let key = candidate.to_ascii_lowercase();
        match table.get(&key) {
            Some((EntryKind::Symlink, Some(next_target))) => {
                hops += 1;
                if hops > MAX_SYMLINK_HOPS {
                    return Err(format!(
                        "tarball symlink '{rel_path}' exceeds symlink hop limit"
                    ));
                }
                validate_symlink_target_syntax(&candidate, next_target)?;
                cur.pop();
                pending.extend(next_target.split('/').rev().map(str::to_owned));
            }
            Some((EntryKind::Symlink, None)) => {
                return Err(format!("tarball symlink '{candidate}' is missing target"));
            }
            Some((EntryKind::File, _)) if !pending.is_empty() => {
                return Err(format!(
                    "tarball symlink '{rel_path}' traverses file '{candidate}'"
                ));
            }
            Some((EntryKind::File | EntryKind::Dir, _)) | None => {}
        }
    }
    Ok(cur.join("/"))
}

fn verify_symlink_on_disk(canon_root: &Path, rel_path: &str) -> Result<(), String> {
    let link_path = canon_root.join(rel_path);
    let parent = link_path
        .parent()
        .ok_or_else(|| format!("tarball symlink '{rel_path}' has no parent"))?;
    let canon_parent = fs::canonicalize(parent)
        .map_err(|e| format!("tarball symlink '{rel_path}' parent invalid: {e}"))?;
    if !canon_parent.starts_with(canon_root) {
        return Err(format!(
            "tarball symlink '{rel_path}' parent escapes archive root"
        ));
    }
    match fs::canonicalize(&link_path) {
        Ok(resolved) => {
            if !resolved.starts_with(canon_root) {
                return Err(format!(
                    "tarball symlink '{rel_path}' resolves outside archive root"
                ));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            verify_dangling_on_disk(canon_root, rel_path, &canon_parent, &link_path)?;
        }
        Err(err) => {
            return Err(format!(
                "tarball symlink '{rel_path}' cannot be resolved: {err}"
            ));
        }
    }
    Ok(())
}

fn verify_dangling_on_disk(
    canon_root: &Path,
    rel_path: &str,
    canon_parent: &Path,
    link_path: &Path,
) -> Result<(), String> {
    let raw_target = fs::read_link(link_path)
        .map_err(|e| format!("tarball symlink '{rel_path}' read_link failed: {e}"))?;
    let target_str = raw_target
        .to_str()
        .ok_or_else(|| format!("tarball symlink '{rel_path}' target is not UTF-8"))?;
    validate_symlink_target_syntax(rel_path, target_str)?;

    let mut cur = canon_parent.to_path_buf();
    let mut pending: Vec<String> = target_str.split('/').rev().map(str::to_owned).collect();
    let mut hops = 0usize;
    let mut missing_depth = 0usize;

    while let Some(seg) = pending.pop() {
        if seg.is_empty() || seg == "." {
            continue;
        }
        if seg.eq_ignore_ascii_case(".git") {
            return Err(format!("tarball symlink '{rel_path}' traverses .git"));
        }
        if seg == ".." {
            if missing_depth > 0 {
                missing_depth -= 1;
            } else if cur == canon_root || !cur.pop() || !cur.starts_with(canon_root) {
                return Err(format!(
                    "tarball symlink '{rel_path}' target escapes archive root"
                ));
            }
            continue;
        }
        if missing_depth > 0 {
            missing_depth += 1;
            continue;
        }
        step_on_disk(
            canon_root,
            rel_path,
            &seg,
            &mut cur,
            &mut pending,
            &mut hops,
            &mut missing_depth,
        )?;
    }
    Ok(())
}

fn step_on_disk(
    canon_root: &Path,
    rel_path: &str,
    seg: &str,
    cur: &mut std::path::PathBuf,
    pending: &mut Vec<String>,
    hops: &mut usize,
    missing_depth: &mut usize,
) -> Result<(), String> {
    let next = cur.join(seg);
    match fs::symlink_metadata(&next) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            *missing_depth = 1;
        }
        Err(err) => {
            return Err(format!(
                "tarball symlink '{rel_path}' cannot inspect target: {err}"
            ));
        }
        Ok(meta) if meta.file_type().is_symlink() => {
            *hops += 1;
            if *hops > MAX_SYMLINK_HOPS {
                return Err(format!(
                    "tarball symlink '{rel_path}' exceeds symlink hop limit"
                ));
            }
            let hop_raw = fs::read_link(&next)
                .map_err(|e| format!("tarball symlink '{rel_path}' hop read failed: {e}"))?;
            let hop_str = hop_raw
                .to_str()
                .ok_or_else(|| format!("tarball symlink '{rel_path}' hop target is not UTF-8"))?;
            validate_symlink_target_syntax(rel_path, hop_str)?;
            pending.extend(hop_str.split('/').rev().map(str::to_owned));
        }
        Ok(meta) if meta.is_dir() => {
            let canon_next = fs::canonicalize(&next)
                .map_err(|e| format!("tarball symlink '{rel_path}' dir check failed: {e}"))?;
            if !canon_next.starts_with(canon_root) {
                return Err(format!(
                    "tarball symlink '{rel_path}' target escapes archive root"
                ));
            }
            *cur = canon_next;
        }
        Ok(_) if !pending.is_empty() => {
            return Err(format!(
                "tarball symlink '{rel_path}' traverses non-directory '{seg}'"
            ));
        }
        Ok(_) => *cur = next,
    }
    Ok(())
}

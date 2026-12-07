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
    let mut table: BTreeMap<&str, (&EntryKind, Option<&str>)> = BTreeMap::new();
    for entry in entries {
        validate_entry_path(&entry.path)?;
        if table
            .insert(entry.path.as_str(), (&entry.kind, entry.target.as_deref()))
            .is_some()
        {
            return Err(format!("tarball contains duplicate path '{}'", entry.path));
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
        let resolved_rel = resolve_symlink_in_table(&entry.path, target, &table)?;
        if let Some(canon) = canon_root {
            verify_symlink_on_disk(canon, &entry.path, &resolved_rel)?;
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
        .any(|p| p.is_empty() || p == "." || p == ".." || p == ".git")
    {
        return Err(format!("tarball contains a forbidden path '{rel_path}'"));
    }
    Ok(())
}

fn verify_parent_chain(
    rel_path: &str,
    table: &BTreeMap<&str, (&EntryKind, Option<&str>)>,
) -> Result<(), String> {
    for (idx, ch) in rel_path.char_indices() {
        if ch != '/' {
            continue;
        }
        let ancestor = &rel_path[..idx];
        if let Some((kind, _)) = table.get(ancestor) {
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
    table: &BTreeMap<&str, (&EntryKind, Option<&str>)>,
) -> Result<String, String> {
    let mut cur: Vec<String> = match rel_path.rsplit_once('/') {
        Some((parent, _)) => parent.split('/').map(str::to_owned).collect(),
        None => Vec::new(),
    };
    let mut pending: Vec<String> = target.split('/').rev().map(str::to_owned).collect();
    let mut hops = 0usize;

    while let Some(seg) = pending.pop() {
        match seg.as_str() {
            "" | "." => continue,
            ".." => {
                if cur.pop().is_none() {
                    return Err(format!("tarball symlink '{rel_path}' escapes archive root"));
                }
            }
            ".git" => {
                return Err(format!("tarball symlink '{rel_path}' traverses .git"));
            }
            _ => {
                cur.push(seg);
                let candidate = cur.join("/");
                match table.get(candidate.as_str()) {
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
        }
    }
    Ok(cur.join("/"))
}

fn verify_symlink_on_disk(
    canon_root: &Path,
    rel_path: &str,
    resolved_rel: &str,
) -> Result<(), String> {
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
            let expected = if resolved_rel.is_empty() {
                canon_root.to_path_buf()
            } else {
                canon_root.join(resolved_rel)
            };
            let mut probe = expected.as_path();
            while !probe.exists() {
                probe = probe.parent().ok_or_else(|| {
                    format!("tarball symlink '{rel_path}' target has no valid ancestor")
                })?;
            }
            let canon_probe = fs::canonicalize(probe)
                .map_err(|e| format!("tarball symlink '{rel_path}' ancestor check failed: {e}"))?;
            if !canon_probe.starts_with(canon_root) {
                return Err(format!(
                    "tarball symlink '{rel_path}' target escapes archive root"
                ));
            }
        }
        Err(err) => {
            return Err(format!(
                "tarball symlink '{rel_path}' cannot be resolved: {err}"
            ));
        }
    }
    Ok(())
}

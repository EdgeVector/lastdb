//! Registry-mirrored source tarball download, verification, and receipt manifest checks.
//!
//! A successful tarball unpack plants a detached-HEAD stub under `.git/` so prepare
//! scripts that call `git rev-parse HEAD` still learn the listed commit. The stub is
//! not a real checkout: verification keeps using the tarball receipt manifest.

use std::fs;
use std::io::Read as _;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};

use serde::{Deserialize, Serialize};

use super::managed_tarball_extract::{unpack_tar_stream, EntryKind, TarballManifestEntry};
use super::{str_err, ListEntry, Resolution};

pub(super) const TARBALL_MANIFEST_FILE: &str = ".lastdb-tarball-manifest.json";
/// Marker that `.git` is the LastDB detached-HEAD stub, not a cloned repository.
const TARBALL_HEAD_STUB: &str = "lastdb-tarball-head";
const MAX_TAR_STREAM_BYTES: usize =
    lastdb_cloud_api::registry::MAX_APP_TARBALL_UNCOMPRESSED_BYTES + 4 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct TarballManifest {
    pub(super) sha: String,
    pub(super) tarball_sha256: String,
    pub(super) entries: Vec<TarballManifestEntry>,
}

pub(super) fn write_manifest(
    stage: &Path,
    sha: &str,
    tarball_sha256: &str,
    entries: Vec<TarballManifestEntry>,
) -> Result<(), String> {
    let manifest = TarballManifest {
        sha: sha.to_owned(),
        tarball_sha256: tarball_sha256.to_owned(),
        entries,
    };
    let encoded = serde_json::to_vec(&manifest).map_err(str_err)?;
    fs::write(stage.join(TARBALL_MANIFEST_FILE), encoded).map_err(str_err)
}

pub(super) fn read_tarball_sha256(version_dir: &Path) -> Option<String> {
    let raw = fs::read(version_dir.join(TARBALL_MANIFEST_FILE)).ok()?;
    let manifest: TarballManifest = serde_json::from_slice(&raw).ok()?;
    Some(manifest.tarball_sha256)
}

struct TempArchive(PathBuf);

impl Drop for TempArchive {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

pub(super) fn fetch_source(checkout: &Path, resolution: &Resolution) -> Result<(), String> {
    if fetch_and_unpack(checkout, resolution)? {
        return Ok(());
    }
    if resolution.raw_base.is_some() {
        return Err(format!(
            "signed registry tarball metadata is missing for {}@{}",
            resolution.entry.app_id, resolution.entry.sha
        ));
    }
    super::managed_manifest::clone_source(checkout, &resolution.entry)
}

pub(super) fn verify_source(source: &Path, expected_sha: &str) -> Result<(), String> {
    // A tarball stub has `.git` only so prepare can run `git rev-parse HEAD`.
    // Integrity still comes from the tarball receipt, not `git diff`.
    if source.join(".git").exists() && !is_tarball_head_stub(source) {
        super::managed_manifest::verify_git_source(source, expected_sha)
    } else {
        verify_tarball_source(source, expected_sha)
    }
}

/// Commit SHA of an installed source: detached HEAD (clone or tarball stub), else
/// the parent tarball receipt. Used as `LASTDB_APP_SHA` for install steps.
pub(super) fn read_installed_sha(source: &Path) -> Option<String> {
    if let Ok(head) = fs::read_to_string(source.join(".git").join("HEAD")) {
        let trimmed = head.trim();
        if trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Some(trimmed.to_owned());
        }
    }
    let parent = source.parent()?;
    let raw = fs::read(parent.join(TARBALL_MANIFEST_FILE)).ok()?;
    let manifest: TarballManifest = serde_json::from_slice(&raw).ok()?;
    Some(manifest.sha)
}

fn fetch_and_unpack(checkout: &Path, resolution: &Resolution) -> Result<bool, String> {
    let Some(meta) = resolution.tarball.as_ref() else {
        return Ok(false);
    };
    let entry = &resolution.entry;
    let bytes = download_tarball(resolution, entry, meta)?;
    if bytes.len() as u64 != meta.size {
        return Err(format!(
            "tarball size mismatch for {}@{}: expected {} bytes, got {}",
            entry.app_id,
            entry.sha,
            meta.size,
            bytes.len()
        ));
    }
    let actual_sha256 = fold_db::hex::sha256_hex(&bytes);
    if actual_sha256 != meta.sha256 {
        return Err(format!(
            "tarball SHA-256 mismatch for {}@{}: expected {}, got {actual_sha256}",
            entry.app_id, entry.sha, meta.sha256
        ));
    }
    let tar_bytes = gunzip_bounded(checkout, &bytes)?;
    let entries = unpack_tar_stream(checkout, &tar_bytes)?;
    let parent = checkout
        .parent()
        .ok_or("tarball staging parent is missing")?;
    write_manifest(parent, &entry.sha, &actual_sha256, entries)?;
    // Prepare scripts (lastcorp, papercuts) call `git rev-parse HEAD` for the
    // release tag. The archive has no `.git`; plant a detached HEAD stub.
    write_tarball_head_stub(checkout, &entry.sha)?;
    Ok(true)
}

pub(super) fn write_tarball_head_stub(checkout: &Path, sha: &str) -> Result<(), String> {
    let git = checkout.join(".git");
    // `git rev-parse HEAD` needs objects/ and refs/ even for a detached SHA with
    // no objects. Without them Git says the tree is not a repository.
    fs::create_dir_all(git.join("objects")).map_err(str_err)?;
    fs::create_dir_all(git.join("refs")).map_err(str_err)?;
    fs::write(git.join("HEAD"), format!("{sha}\n")).map_err(str_err)?;
    fs::write(git.join(TARBALL_HEAD_STUB), format!("{sha}\n")).map_err(str_err)?;
    Ok(())
}

fn is_tarball_head_stub(source: &Path) -> bool {
    source.join(".git").join(TARBALL_HEAD_STUB).is_file()
}

fn verify_tarball_head_stub(source: &Path, expected_sha: &str) -> Result<(), String> {
    let stub = fs::read_to_string(source.join(".git").join(TARBALL_HEAD_STUB))
        .map_err(|_| "tarball source unexpectedly contains .git".to_owned())?;
    let head = fs::read_to_string(source.join(".git").join("HEAD"))
        .map_err(|_| "tarball source unexpectedly contains .git".to_owned())?;
    if stub.trim() != expected_sha || head.trim() != expected_sha {
        return Err("installed source commit drift".into());
    }
    Ok(())
}

fn download_tarball(
    resolution: &Resolution,
    entry: &ListEntry,
    meta: &app_identity_crypto::RegistryTarballMeta,
) -> Result<Vec<u8>, String> {
    if let Some(base) = resolution.raw_base.as_deref() {
        if !base.starts_with("https://") {
            return Err("registry list URL must use HTTPS".into());
        }
        let url = format!(
            "{}/tarballs/{}/{}.tar.gz",
            base.trim_end_matches('/'),
            entry.app_id,
            entry.sha
        );
        let shown = format!("tarball {}@{}", entry.app_id, entry.sha);
        let client = super::registry_http_client()?;
        return crate::block_on(
            "app tarball",
            super::fetch_url_capped(client, &url, &shown, meta.size),
        )
        .map_err(|err| {
            err.replacen(
                super::ABSENT,
                "signed registry tarball is missing from registry",
                1,
            )
        });
    }
    let Some(dir_base) =
        super::strip_interface_suffix(&resolution.index, &entry.channel, entry.api_version)
    else {
        return Err(format!(
            "cannot resolve signed tarball location for index '{}'",
            resolution.index
        ));
    };
    let archive_path = Path::new(dir_base)
        .join("tarballs")
        .join(&entry.app_id)
        .join(format!("{}.tar.gz", entry.sha));
    let file_meta = fs::metadata(&archive_path).map_err(|e| {
        format!(
            "signed local registry tarball {} is missing or unreadable: {e}",
            archive_path.display()
        )
    })?;
    if !file_meta.is_file() || file_meta.len() > meta.size {
        return Err(format!(
            "local registry tarball {} exceeds listed size {}",
            archive_path.display(),
            meta.size
        ));
    }
    fs::read(&archive_path).map_err(str_err)
}

struct TempPreflightDir(PathBuf);

impl Drop for TempPreflightDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn preflight_tarball(
    gz_bytes: &[u8],
    expected_app_id: &str,
    expected_version: &str,
) -> Result<Vec<super::skills::Skill>, String> {
    let stage_root = TempPreflightDir(
        std::env::temp_dir().join(format!("lastdb-tarball-preflight-{}", uuid::Uuid::new_v4())),
    );
    let checkout = stage_root.0.join("checkout");
    fs::create_dir_all(&checkout).map_err(str_err)?;
    let tar_bytes = gunzip_bounded(&checkout, gz_bytes)?;
    unpack_tar_stream(&checkout, &tar_bytes)?;
    let raw = super::managed_manifest::read_manifest(&checkout)?;
    let manifest: serde_json::Value = serde_json::from_slice(&raw)
        .map_err(|e| format!("tarball lastdb-app.json is not valid JSON: {e}"))?;
    if manifest["app_id"].as_str() != Some(expected_app_id) {
        return Err("tarball lastdb-app.json app_id differs from listing".into());
    }
    if manifest["version"].as_str() != Some(expected_version) {
        return Err("tarball lastdb-app.json version differs from listing".into());
    }
    super::skills::read(&checkout, &manifest)
}

pub(super) fn read_catalog_skills(
    resolution: &Resolution,
) -> Result<Vec<super::skills::Skill>, String> {
    let Some(meta) = &resolution.tarball else {
        return Ok(Vec::new());
    };
    let entry = &resolution.entry;
    if meta.publisher_key != entry.publisher_key {
        return Err("tarball publisher key does not match the release listing".into());
    }
    let bytes = download_tarball(resolution, entry, meta)?;
    if bytes.len() as u64 != meta.size || fold_db::hex::sha256_hex(&bytes) != meta.sha256 {
        return Err("source archive differs from the signed tarball size or digest".into());
    }
    preflight_tarball(&bytes, &entry.app_id, &entry.app_version)
}

fn gunzip_bounded(checkout: &Path, gz_bytes: &[u8]) -> Result<Vec<u8>, String> {
    let parent = checkout
        .parent()
        .ok_or("tarball staging parent is missing")?;
    let archive = TempArchive(parent.join("source.tar.gz"));
    fs::write(&archive.0, gz_bytes).map_err(str_err)?;
    let gzip_bin = ["/usr/bin/gzip", "/bin/gzip"]
        .into_iter()
        .find(|p| Path::new(p).is_file())
        .ok_or("gzip binary not found at /usr/bin/gzip or /bin/gzip")?;
    let mut child = Command::new(gzip_bin)
        .args(["-dc"])
        .arg(&archive.0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("failed to start gzip: {e}"))?;
    let mut out = Vec::new();
    let stdout = child.stdout.take().ok_or("failed to capture gzip stdout")?;
    stdout
        .take(MAX_TAR_STREAM_BYTES as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| format!("failed to read gzip output: {e}"))?;
    if out.len() > MAX_TAR_STREAM_BYTES {
        let _ = child.kill();
        let _ = child.wait();
        return Err("tarball uncompressed stream exceeds 32 MiB limit".into());
    }
    let output = child
        .wait_with_output()
        .map_err(|e| format!("gzip decompression failed: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "tarball gzip decompression failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(out)
}

fn verify_tarball_source(source: &Path, expected_sha: &str) -> Result<(), String> {
    if source.join(".git").exists() {
        verify_tarball_head_stub(source, expected_sha)?;
    }
    let parent = source
        .parent()
        .ok_or("installed source parent directory is missing")?;
    let manifest_path = parent.join(TARBALL_MANIFEST_FILE);
    let raw = fs::read(&manifest_path).map_err(|_| {
        "installed source has neither .git checkout nor tarball manifest".to_owned()
    })?;
    let manifest: TarballManifest = serde_json::from_slice(&raw)
        .map_err(|_| "installed tarball manifest is invalid".to_owned())?;
    if manifest.sha != expected_sha {
        return Err("installed source commit drift".into());
    }
    let canon_source = fs::canonicalize(source).map_err(str_err)?;
    let mut has_app_manifest = false;
    for entry in &manifest.entries {
        verify_manifest_entry(source, &canon_source, entry)?;
        if entry.path == "lastdb-app.json" && entry.kind == EntryKind::File {
            has_app_manifest = true;
        }
    }
    super::managed_tarball_symlinks::verify_archive_symlinks(
        &manifest.entries,
        Some(&canon_source),
    )
    .map_err(|_| "installed tracked source changed".to_owned())?;
    if !has_app_manifest {
        return Err("installed tarball manifest is missing lastdb-app.json".into());
    }
    Ok(())
}

fn verify_manifest_entry(
    source: &Path,
    canon_source: &Path,
    entry: &TarballManifestEntry,
) -> Result<(), String> {
    let rel = Path::new(&entry.path);
    if rel.as_os_str().is_empty()
        || rel.is_absolute()
        || !rel.components().all(|c| matches!(c, Component::Normal(_)))
    {
        return Err("installed tarball manifest contains an invalid path".into());
    }
    let path = source.join(rel);
    let meta =
        fs::symlink_metadata(&path).map_err(|_| "installed tracked source changed".to_owned())?;
    if let Some(parent_dir) = path.parent() {
        let canon_parent = fs::canonicalize(parent_dir)
            .map_err(|_| "installed tracked source changed".to_owned())?;
        if !canon_parent.starts_with(canon_source) {
            return Err("installed tracked source changed".into());
        }
    }
    match entry.kind {
        EntryKind::Dir => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err("installed tracked source changed".into());
            }
        }
        EntryKind::Symlink => {
            if !meta.file_type().is_symlink() {
                return Err("installed tracked source changed".into());
            }
            let actual_target =
                fs::read_link(&path).map_err(|_| "installed tracked source changed".to_owned())?;
            if entry.target.as_deref() != actual_target.to_str() {
                return Err("installed tracked source changed".into());
            }
        }
        EntryKind::File => {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err("installed tracked source changed".into());
            }
            #[cfg(unix)]
            if (meta.permissions().mode() & 0o111 != 0) != entry.executable {
                return Err("installed tracked source changed".into());
            }
            let bytes =
                fs::read(&path).map_err(|_| "installed tracked source changed".to_owned())?;
            if entry.sha256.as_deref() != Some(fold_db::hex::sha256_hex(&bytes).as_str()) {
                return Err("installed tracked source changed".into());
            }
        }
    }
    Ok(())
}

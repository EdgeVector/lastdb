//! Registry-mirrored source tarball download, safe extraction, and verification.

use std::fs::{self, File};
use std::io::Read as _;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};

use serde::{Deserialize, Serialize};

use super::{str_err, ListEntry, Resolution};

const TARBALL_MANIFEST_FILE: &str = ".lastdb-tarball-manifest.json";
const MAX_TAR_MEMBERS: usize = 4096;
const MAX_TAR_UNCOMPRESSED_BYTES: usize =
    exemem_cloud_api::registry::MAX_APP_TARBALL_UNCOMPRESSED_BYTES;
const MAX_TAR_STREAM_BYTES: usize = MAX_TAR_UNCOMPRESSED_BYTES + 4 * 1024 * 1024;
const TAR_BLOCK: usize = 512;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum EntryKind {
    File,
    Dir,
    Symlink,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TarballManifestEntry {
    path: String,
    kind: EntryKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target: Option<String>,
    #[serde(default)]
    executable: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TarballManifest {
    sha: String,
    tarball_sha256: String,
    entries: Vec<TarballManifestEntry>,
}

struct TempArchive(PathBuf);

impl Drop for TempArchive {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

pub(super) fn fetch_and_unpack(checkout: &Path, resolution: &Resolution) -> Result<bool, String> {
    let Some(meta) = resolution.tarball.as_ref() else {
        return Ok(false);
    };
    let entry = &resolution.entry;
    let Some(bytes) = download_tarball(resolution, entry, meta)? else {
        return Ok(false);
    };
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
    let manifest = TarballManifest {
        sha: entry.sha.clone(),
        tarball_sha256: actual_sha256,
        entries,
    };
    let encoded = serde_json::to_vec(&manifest).map_err(str_err)?;
    fs::write(parent.join(TARBALL_MANIFEST_FILE), encoded).map_err(str_err)?;
    Ok(true)
}

fn download_tarball(
    resolution: &Resolution,
    entry: &ListEntry,
    meta: &app_identity_crypto::RegistryTarballMeta,
) -> Result<Option<Vec<u8>>, String> {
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
        match crate::block_on(
            "app tarball",
            super::fetch_url_capped(client, &url, &shown, meta.size),
        ) {
            Ok(bytes) => return Ok(Some(bytes)),
            Err(err) if err.starts_with(super::ABSENT) => return Ok(None),
            Err(err) => return Err(err),
        }
    }
    let suffix = format!("/{}/api/{}.json", entry.channel, entry.api_version);
    let Some(dir_base) = resolution.index.strip_suffix(&suffix) else {
        return Ok(None);
    };
    let archive_path = Path::new(dir_base)
        .join("tarballs")
        .join(&entry.app_id)
        .join(format!("{}.tar.gz", entry.sha));
    match fs::metadata(&archive_path) {
        Ok(file_meta) => {
            if !file_meta.is_file() || file_meta.len() > meta.size {
                return Err(format!(
                    "local registry tarball {} exceeds listed size {}",
                    archive_path.display(),
                    meta.size
                ));
            }
            fs::read(&archive_path).map(Some).map_err(str_err)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(str_err(err)),
    }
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

#[derive(Default)]
struct PaxOverrides {
    path: Option<String>,
    linkpath: Option<String>,
    size: Option<u64>,
}

fn unpack_tar_stream(checkout: &Path, stream: &[u8]) -> Result<Vec<TarballManifestEntry>, String> {
    fs::create_dir_all(checkout).map_err(str_err)?;
    let mut offset = 0usize;
    let mut member_count = 0usize;
    let mut total_uncompressed = 0usize;
    let mut has_manifest = false;
    let mut pax = PaxOverrides::default();
    let mut entries = Vec::new();

    while offset + TAR_BLOCK <= stream.len() {
        let header = &stream[offset..offset + TAR_BLOCK];
        offset += TAR_BLOCK;
        if header.iter().all(|&b| b == 0) {
            break;
        }
        verify_tar_checksum(header)?;
        let typeflag = header[156];
        let header_size = parse_tar_size(&header[124..136])?;
        let data_size = pax.size.take().unwrap_or(header_size);
        let data_end = offset
            .checked_add(data_size as usize)
            .ok_or("tarball member size overflow")?;
        if data_end > stream.len() {
            return Err("tarball archive is truncated".into());
        }
        let payload = &stream[offset..data_end];
        let padded = (data_size as usize).div_ceil(TAR_BLOCK) * TAR_BLOCK;
        offset = offset
            .checked_add(padded)
            .ok_or("tarball block offset overflow")?;
        if offset > stream.len() {
            return Err("tarball archive padding is truncated".into());
        }

        match typeflag {
            b'g' => continue,
            b'x' => {
                parse_pax_records(payload, &mut pax)?;
                continue;
            }
            b'L' => {
                pax.path = Some(trim_nul_utf8(payload)?.to_owned());
                continue;
            }
            b'K' => {
                pax.linkpath = Some(trim_nul_utf8(payload)?.to_owned());
                continue;
            }
            b'0' | b'\0' | b'2' | b'5' => {}
            _ => return Err("tarball contains an unsupported member type".into()),
        }

        member_count += 1;
        if member_count > MAX_TAR_MEMBERS {
            return Err(format!("tarball exceeds {MAX_TAR_MEMBERS} member limit"));
        }
        let raw_name = pax.path.take().map_or_else(|| ustar_path(header), Ok)?;
        let norm_opt = normalize_tar_path(&raw_name, typeflag == b'5')?;
        let pax_link = pax.linkpath.take();
        let Some(rel_path) = norm_opt else {
            continue;
        };

        if typeflag == b'5' {
            ensure_real_dir(checkout, &rel_path)?;
            entries.push(TarballManifestEntry {
                path: rel_path,
                kind: EntryKind::Dir,
                sha256: None,
                target: None,
                executable: false,
            });
        } else if typeflag == b'2' {
            let link_target =
                pax_link.map_or_else(|| trim_nul_utf8(&header[157..257]).map(str::to_owned), Ok)?;
            validate_symlink_target(&rel_path, &link_target)?;
            let dest = prepare_entry_dest(checkout, &rel_path)?;
            #[cfg(unix)]
            std::os::unix::fs::symlink(&link_target, &dest).map_err(str_err)?;
            #[cfg(not(unix))]
            return Err("managed app tarballs require a Unix host".into());
            entries.push(TarballManifestEntry {
                path: rel_path,
                kind: EntryKind::Symlink,
                sha256: None,
                target: Some(link_target),
                executable: false,
            });
        } else {
            let file_len = payload.len();
            total_uncompressed = total_uncompressed
                .checked_add(file_len)
                .ok_or("tarball uncompressed size overflow")?;
            if total_uncompressed > MAX_TAR_UNCOMPRESSED_BYTES {
                return Err("tarball uncompressed size exceeds 32 MiB limit".into());
            }
            let mode = parse_tar_octal(&header[100..108])?;
            let executable = (mode & 0o111) != 0;
            let dest = prepare_entry_dest(checkout, &rel_path)?;
            fs::write(&dest, payload).map_err(str_err)?;
            #[cfg(unix)]
            {
                let perm = if executable { 0o755 } else { 0o644 };
                fs::set_permissions(&dest, fs::Permissions::from_mode(perm)).map_err(str_err)?;
            }
            if rel_path == "lastdb-app.json" {
                has_manifest = true;
            }
            entries.push(TarballManifestEntry {
                path: rel_path,
                kind: EntryKind::File,
                sha256: Some(fold_db::hex::sha256_hex(payload)),
                target: None,
                executable,
            });
        }
    }

    if !has_manifest {
        return Err("tarball must contain a regular lastdb-app.json at archive root".into());
    }
    Ok(entries)
}

fn verify_tar_checksum(header: &[u8]) -> Result<(), String> {
    let expected = parse_tar_octal(&header[148..156])?;
    let mut sum: u64 = 0;
    for (idx, &byte) in header.iter().enumerate() {
        sum += u64::from(if (148..156).contains(&idx) {
            b' '
        } else {
            byte
        });
    }
    if sum != expected {
        return Err("tarball header checksum is invalid".into());
    }
    Ok(())
}

fn parse_tar_octal(field: &[u8]) -> Result<u64, String> {
    let trimmed = field
        .iter()
        .copied()
        .take_while(|&b| b != 0)
        .collect::<Vec<_>>();
    let text = std::str::from_utf8(&trimmed)
        .map_err(|_| "tarball header octal field is not UTF-8")?
        .trim();
    if text.is_empty() {
        return Ok(0);
    }
    u64::from_str_radix(text, 8).map_err(|_| "invalid octal field in tarball header".into())
}

fn parse_tar_size(field: &[u8]) -> Result<u64, String> {
    if field.first().is_some_and(|&b| b & 0x80 != 0) {
        if field[0] != 0x80 {
            return Err("negative base-256 size in tarball header".into());
        }
        let mut val: u64 = 0;
        for &b in &field[1..] {
            val = val.checked_shl(8).ok_or("tarball member size overflow")? | u64::from(b);
        }
        return Ok(val);
    }
    parse_tar_octal(field)
}

fn parse_pax_records(payload: &[u8], pax: &mut PaxOverrides) -> Result<(), String> {
    let text = std::str::from_utf8(payload).map_err(|_| "PAX header is not UTF-8")?;
    let bytes = text.as_bytes();
    let mut pos = 0usize;
    while pos < bytes.len() {
        let rest = &text[pos..];
        let Some(space_idx) = rest.find(' ') else {
            return Err("malformed PAX extended header record".into());
        };
        let len: usize = rest[..space_idx]
            .parse()
            .map_err(|_| "invalid PAX record length")?;
        if len == 0 || pos + len > bytes.len() {
            return Err("invalid PAX record bounds".into());
        }
        let record = &text[pos + space_idx + 1..pos + len];
        let record = record
            .strip_suffix('\n')
            .ok_or("PAX record missing trailing newline")?;
        if let Some((key, val)) = record.split_once('=') {
            match key {
                "path" => pax.path = Some(val.to_owned()),
                "linkpath" => pax.linkpath = Some(val.to_owned()),
                "size" => {
                    pax.size = Some(val.parse().map_err(|_| "invalid PAX size override")?);
                }
                _ => {}
            }
        }
        pos += len;
    }
    Ok(())
}

fn trim_nul_utf8(bytes: &[u8]) -> Result<&str, String> {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    std::str::from_utf8(&bytes[..end]).map_err(|_| "tarball header path is not UTF-8".into())
}

fn ustar_path(header: &[u8]) -> Result<String, String> {
    let name = trim_nul_utf8(&header[0..100])?;
    let prefix = trim_nul_utf8(&header[345..500])?;
    if prefix.is_empty() {
        Ok(name.to_owned())
    } else {
        Ok(format!("{prefix}/{name}"))
    }
}

fn normalize_tar_path(raw: &str, is_dir: bool) -> Result<Option<String>, String> {
    if raw.contains('\0') || raw.starts_with('/') {
        return Err("tarball contains an invalid or absolute path".into());
    }
    let mut s = raw.trim_end_matches('/');
    while let Some(rest) = s.strip_prefix("./") {
        s = rest;
    }
    if s.is_empty() || s == "." {
        return if is_dir {
            Ok(None)
        } else {
            Err("tarball contains an empty file path".into())
        };
    }
    let parts: Vec<&str> = s.split('/').collect();
    if parts
        .iter()
        .any(|p| p.is_empty() || *p == "." || *p == ".." || *p == ".git")
    {
        return Err(format!("tarball contains a forbidden path '{raw}'"));
    }
    Ok(Some(parts.join("/")))
}

fn validate_symlink_target(rel_path: &str, target: &str) -> Result<(), String> {
    if target.is_empty() || target.contains('\0') || target.starts_with('/') {
        return Err(format!(
            "tarball symlink '{rel_path}' has an invalid target"
        ));
    }
    let parent_depth = Path::new(rel_path)
        .parent()
        .map_or(0usize, |p| p.components().count());
    let mut depth = isize::try_from(parent_depth).unwrap_or(isize::MAX);
    for seg in target.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                depth -= 1;
                if depth < 0 {
                    return Err(format!("tarball symlink '{rel_path}' escapes archive root"));
                }
            }
            _ => depth += 1,
        }
    }
    Ok(())
}

fn ensure_real_dir(root: &Path, rel: &str) -> Result<(), String> {
    let mut cur = root.to_path_buf();
    for seg in rel.split('/') {
        cur.push(seg);
        match fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return Err(format!(
                        "tarball path '{rel}' conflicts with non-directory entry"
                    ));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                fs::create_dir(&cur).map_err(str_err)?;
            }
            Err(err) => return Err(str_err(err)),
        }
    }
    Ok(())
}

fn prepare_entry_dest(root: &Path, rel: &str) -> Result<PathBuf, String> {
    if let Some(parent) = Path::new(rel)
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
    {
        ensure_real_dir(root, &parent.to_string_lossy())?;
    }
    let dest = root.join(rel);
    if fs::symlink_metadata(&dest).is_ok() {
        return Err(format!("tarball contains duplicate path '{rel}'"));
    }
    Ok(dest)
}

pub(super) fn verify_tarball_source(source: &Path, expected_sha: &str) -> Result<(), String> {
    if source.join(".git").exists() {
        return Err("tarball source unexpectedly contains .git".into());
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
        let rel = Path::new(&entry.path);
        if rel.as_os_str().is_empty()
            || rel.is_absolute()
            || !rel.components().all(|c| matches!(c, Component::Normal(_)))
        {
            return Err("installed tarball manifest contains an invalid path".into());
        }
        let path = source.join(rel);
        let meta = fs::symlink_metadata(&path)
            .map_err(|_| "installed tracked source changed".to_owned())?;
        if let Some(parent_dir) = path.parent() {
            let canon_parent = fs::canonicalize(parent_dir)
                .map_err(|_| "installed tracked source changed".to_owned())?;
            if !canon_parent.starts_with(&canon_source) {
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
                let actual_target = fs::read_link(&path)
                    .map_err(|_| "installed tracked source changed".to_owned())?;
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
                if entry.path == "lastdb-app.json" {
                    has_app_manifest = true;
                }
            }
        }
    }
    if !has_app_manifest {
        return Err("installed tarball manifest is missing lastdb-app.json".into());
    }
    Ok(())
}

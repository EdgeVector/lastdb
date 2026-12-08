//! Safe POSIX ustar/PAX tar stream parsing and bounded extraction.

use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::managed_tarball_symlinks::{validate_symlink_target_syntax, verify_archive_symlinks};
use super::str_err;

pub(super) const MAX_TAR_MEMBERS: usize = 4096;
pub(super) const MAX_TAR_UNCOMPRESSED_BYTES: usize =
    lastdb_cloud_api::registry::MAX_APP_TARBALL_UNCOMPRESSED_BYTES;
const TAR_BLOCK: usize = 512;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum EntryKind {
    File,
    Dir,
    Symlink,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct TarballManifestEntry {
    pub path: String,
    pub kind: EntryKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default)]
    pub executable: bool,
}

#[derive(Default)]
struct PaxOverrides {
    path: Option<String>,
    linkpath: Option<String>,
    size: Option<u64>,
}

impl PaxOverrides {
    fn has_pending(&self) -> bool {
        self.path.is_some() || self.linkpath.is_some() || self.size.is_some()
    }
}

struct UnpackState {
    member_count: usize,
    total_uncompressed: usize,
    has_manifest: bool,
    seen_lower: std::collections::HashSet<String>,
    entries: Vec<TarballManifestEntry>,
}

pub(super) fn unpack_tar_stream(
    checkout: &Path,
    stream: &[u8],
) -> Result<Vec<TarballManifestEntry>, String> {
    fs::create_dir_all(checkout).map_err(str_err)?;
    let mut offset = 0usize;
    let mut pax = PaxOverrides::default();
    let mut state = UnpackState {
        member_count: 0,
        total_uncompressed: 0,
        has_manifest: false,
        seen_lower: std::collections::HashSet::new(),
        entries: Vec::new(),
    };

    while offset + TAR_BLOCK <= stream.len() {
        let header = &stream[offset..offset + TAR_BLOCK];
        offset += TAR_BLOCK;
        if header.iter().all(|&b| b == 0) {
            break;
        }
        verify_tar_checksum(header)?;
        let typeflag = header[156];
        let header_size = parse_tar_size(&header[124..136])?;
        let raw_size = match typeflag {
            b'0' | b'\0' => pax.size.take().unwrap_or(header_size),
            b'2' | b'5' => {
                if pax.size.take().is_some_and(|s| s != 0) {
                    return Err(
                        "tarball directory or symlink cannot carry a non-zero PAX size".into(),
                    );
                }
                header_size
            }
            _ => header_size,
        };
        let data_size = usize::try_from(raw_size).map_err(|_| "tarball member size overflow")?;
        let data_end = offset
            .checked_add(data_size)
            .ok_or("tarball member size overflow")?;
        if data_end > stream.len() {
            return Err("tarball archive is truncated".into());
        }
        let payload = &stream[offset..data_end];
        let padded = data_size
            .div_ceil(TAR_BLOCK)
            .checked_mul(TAR_BLOCK)
            .ok_or("tarball block offset overflow")?;
        offset = offset
            .checked_add(padded)
            .ok_or("tarball block offset overflow")?;
        if offset > stream.len() {
            return Err("tarball archive padding is truncated".into());
        }
        match typeflag {
            b'g' => {
                let mut global_pax = PaxOverrides::default();
                parse_pax_records(payload, &mut global_pax)?;
                if global_pax.has_pending() {
                    return Err(
                        "tarball PAX global path/linkpath/size overrides are forbidden".into(),
                    );
                }
            }
            b'x' => parse_pax_records(payload, &mut pax)?,
            b'L' => pax.path = Some(trim_nul_utf8(payload)?.to_owned()),
            b'K' => pax.linkpath = Some(trim_nul_utf8(payload)?.to_owned()),
            b'0' | b'\0' | b'2' | b'5' => {
                unpack_tar_member(checkout, header, typeflag, payload, &mut pax, &mut state)?;
            }
            _ => return Err("tarball contains an unsupported member type".into()),
        }
    }
    if pax.has_pending() {
        return Err("tarball ends with an unconsumed PAX/GNU extended header".into());
    }
    if !state.has_manifest {
        return Err("tarball must contain a regular lastdb-app.json at archive root".into());
    }
    let canon_checkout = fs::canonicalize(checkout).map_err(str_err)?;
    verify_archive_symlinks(&state.entries, Some(&canon_checkout))?;
    Ok(state.entries)
}

fn unpack_tar_member(
    checkout: &Path,
    header: &[u8],
    typeflag: u8,
    payload: &[u8],
    pax: &mut PaxOverrides,
    state: &mut UnpackState,
) -> Result<(), String> {
    state.member_count += 1;
    if state.member_count > MAX_TAR_MEMBERS {
        return Err(format!("tarball exceeds {MAX_TAR_MEMBERS} member limit"));
    }
    let raw_name = pax.path.take().map_or_else(|| ustar_path(header), Ok)?;
    let norm_opt = normalize_tar_path(&raw_name, typeflag == b'5')?;
    let pax_link = pax.linkpath.take();
    if typeflag != b'2' && pax_link.is_some() {
        return Err("tarball non-symlink member cannot carry a PAX linkpath".into());
    }
    let Some(rel_path) = norm_opt else {
        return Ok(());
    };
    if !state.seen_lower.insert(rel_path.to_ascii_lowercase()) {
        return Err(format!(
            "tarball contains duplicate or case-colliding path '{rel_path}'"
        ));
    }

    if typeflag == b'5' {
        ensure_real_dir(checkout, &rel_path)?;
        state.entries.push(TarballManifestEntry {
            path: rel_path,
            kind: EntryKind::Dir,
            sha256: None,
            target: None,
            executable: false,
        });
        return Ok(());
    }
    if typeflag == b'2' {
        let link_target =
            pax_link.map_or_else(|| trim_nul_utf8(&header[157..257]).map(str::to_owned), Ok)?;
        validate_symlink_target_syntax(&rel_path, &link_target)?;
        let dest = prepare_entry_dest(checkout, &rel_path)?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(&link_target, &dest).map_err(str_err)?;
        #[cfg(not(unix))]
        return Err("managed app tarballs require a Unix host".into());
        state.entries.push(TarballManifestEntry {
            path: rel_path,
            kind: EntryKind::Symlink,
            sha256: None,
            target: Some(link_target),
            executable: false,
        });
        return Ok(());
    }
    state.total_uncompressed = state
        .total_uncompressed
        .checked_add(payload.len())
        .ok_or("tarball uncompressed size overflow")?;
    if state.total_uncompressed > MAX_TAR_UNCOMPRESSED_BYTES {
        return Err("tarball uncompressed size exceeds 32 MiB limit".into());
    }
    let executable = (parse_tar_octal(&header[100..108])? & 0o111) != 0;
    let dest = prepare_entry_dest(checkout, &rel_path)?;
    fs::write(&dest, payload).map_err(str_err)?;
    #[cfg(unix)]
    {
        let perm = if executable { 0o755 } else { 0o644 };
        fs::set_permissions(&dest, fs::Permissions::from_mode(perm)).map_err(str_err)?;
    }
    if rel_path == "lastdb-app.json" {
        state.has_manifest = true;
    }
    state.entries.push(TarballManifestEntry {
        path: rel_path,
        kind: EntryKind::File,
        sha256: Some(fold_db::hex::sha256_hex(payload)),
        target: None,
        executable,
    });
    Ok(())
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
        .any(|p| p.is_empty() || *p == "." || *p == ".." || p.eq_ignore_ascii_case(".git"))
    {
        return Err(format!("tarball contains a forbidden path '{raw}'"));
    }
    Ok(Some(parts.join("/")))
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

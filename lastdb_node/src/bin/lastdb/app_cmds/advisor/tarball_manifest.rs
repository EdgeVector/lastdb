//! Extract `lastdb-app.json` in memory from a SHA-256 verified `.tar.gz` source tarball.

use lastdb_api::local::AppManifest;
use std::io::{Read as _, Write as _};
use std::path::Path;
use std::process::{Command, Stdio};

const TAR_BLOCK: usize = 512;
const MAX_TAR_STREAM_BYTES: usize =
    lastdb_cloud_api::registry::MAX_APP_TARBALL_UNCOMPRESSED_BYTES + 4 * 1024 * 1024;

pub(super) fn extract_manifest(
    gz_bytes: &[u8],
    expected_size: u64,
    expected_sha256: &str,
    max_manifest_bytes: usize,
) -> Result<AppManifest, String> {
    if gz_bytes.len() as u64 != expected_size {
        return Err(format!(
            "tarball size mismatch: expected {expected_size} bytes, got {}",
            gz_bytes.len()
        ));
    }
    let actual_sha256 = fold_db::hex::sha256_hex(gz_bytes);
    if actual_sha256 != expected_sha256 {
        return Err(format!(
            "tarball SHA-256 mismatch: expected {expected_sha256}, got {actual_sha256}"
        ));
    }
    let tar_bytes = gunzip_bounded(gz_bytes)?;
    extract_manifest_from_tar(&tar_bytes, max_manifest_bytes)
}

fn gunzip_bounded(gz_bytes: &[u8]) -> Result<Vec<u8>, String> {
    let gzip_bin = ["/usr/bin/gzip", "/bin/gzip"]
        .into_iter()
        .find(|p| Path::new(p).is_file())
        .ok_or("gzip binary not found at /usr/bin/gzip or /bin/gzip")?;
    let mut child = Command::new(gzip_bin)
        .args(["-dc"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("failed to start gzip: {e}"))?;
    let mut stdin = child.stdin.take().ok_or("failed to open gzip stdin")?;
    let stdout = child.stdout.take().ok_or("failed to capture gzip stdout")?;
    let out = std::thread::scope(|scope| -> Result<Vec<u8>, String> {
        let writer = scope.spawn(move || {
            let _ = stdin.write_all(gz_bytes);
        });
        let mut out = Vec::new();
        let read_res = stdout
            .take(MAX_TAR_STREAM_BYTES as u64 + 1)
            .read_to_end(&mut out);
        let _ = writer.join();
        read_res.map_err(|e| format!("failed to read gzip output: {e}"))?;
        Ok(out)
    })?;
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

fn extract_manifest_from_tar(
    stream: &[u8],
    max_manifest_bytes: usize,
) -> Result<AppManifest, String> {
    let mut offset = 0usize;
    let mut pax_path: Option<String> = None;
    let mut pax_size: Option<u64> = None;
    while offset + TAR_BLOCK <= stream.len() {
        let header = &stream[offset..offset + TAR_BLOCK];
        offset += TAR_BLOCK;
        if header.iter().all(|&b| b == 0) {
            break;
        }
        verify_tar_checksum(header)?;
        let typeflag = header[156];
        let header_size = parse_tar_size(&header[124..136])?;
        let raw_size = if matches!(typeflag, b'0' | b'\0') {
            pax_size.take().unwrap_or(header_size)
        } else {
            pax_size.take();
            header_size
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
                let (mut gp_path, mut gp_size) = (None, None);
                parse_pax_records(payload, &mut gp_path, &mut gp_size)?;
                if gp_path.is_some() || gp_size.is_some() {
                    return Err("tarball PAX global overrides are forbidden".into());
                }
            }
            b'x' => parse_pax_records(payload, &mut pax_path, &mut pax_size)?,
            b'L' => pax_path = Some(trim_nul_utf8(payload)?.to_owned()),
            b'0' | b'\0' => {
                let raw_name = pax_path.take().map_or_else(|| ustar_path(header), Ok)?;
                if is_root_manifest(&raw_name) {
                    if payload.len() > max_manifest_bytes {
                        return Err("tarball lastdb-app.json exceeds size limit".into());
                    }
                    return crate::app_registry_index::managed_manifest::parse_manifest(payload)
                        .map_err(|e| format!("tarball {e}"));
                }
            }
            _ => {
                pax_path = None;
            }
        }
    }
    Err("tarball does not contain lastdb-app.json".into())
}

fn is_root_manifest(raw: &str) -> bool {
    let mut s = raw;
    while let Some(rest) = s.strip_prefix("./") {
        s = rest;
    }
    s == "lastdb-app.json"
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
    let trimmed: Vec<u8> = field.iter().copied().take_while(|&b| b != 0).collect();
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

fn parse_pax_records(
    payload: &[u8],
    pax_path: &mut Option<String>,
    pax_size: &mut Option<u64>,
) -> Result<(), String> {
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
        let record = text[pos + space_idx + 1..pos + len]
            .strip_suffix('\n')
            .ok_or("PAX record missing trailing newline")?;
        if let Some((key, val)) = record.split_once('=') {
            match key {
                "path" => *pax_path = Some(val.to_owned()),
                "size" => {
                    *pax_size = Some(val.parse().map_err(|_| "invalid PAX size override")?);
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

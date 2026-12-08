//! Canonical path, user-home resolution, protected-dir preflight, and SBPL quoting helpers.

use std::path::{Path, PathBuf};

pub(super) fn canonical_path(path: &Path) -> PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    let mut missing = Vec::new();
    let mut cur = path;
    while let Some(parent) = cur.parent() {
        if let Some(name) = cur.file_name() {
            missing.push(name);
        }
        if let Ok(mut real) = std::fs::canonicalize(parent) {
            for comp in missing.into_iter().rev() {
                real.push(comp);
            }
            return real;
        }
        cur = parent;
    }
    path.to_path_buf()
}

pub(super) fn validated_path_str(path: &Path) -> Result<&str, String> {
    let text = path
        .to_str()
        .ok_or_else(|| "sandbox path is not valid UTF-8".to_owned())?;
    if text.is_empty() || text.contains(['\0', '\n', '\r']) {
        return Err("sandbox path contains forbidden control characters".into());
    }
    Ok(text)
}

#[cfg(unix)]
fn passwd_user_home() -> Option<PathBuf> {
    use std::ffi::{CStr, OsStr};
    use std::os::unix::ffi::OsStrExt as _;
    let uid = unsafe { libc::geteuid() };
    let mut pwd = unsafe { std::mem::zeroed::<libc::passwd>() };
    let mut result: *mut libc::passwd = std::ptr::null_mut();
    let mut buf = vec![0 as libc::c_char; 4096];
    let rc = unsafe { libc::getpwuid_r(uid, &mut pwd, buf.as_mut_ptr(), buf.len(), &mut result) };
    if rc != 0 || result.is_null() || pwd.pw_dir.is_null() {
        return None;
    }
    let bytes = unsafe { CStr::from_ptr(pwd.pw_dir) }.to_bytes();
    (!bytes.is_empty()).then(|| PathBuf::from(OsStr::from_bytes(bytes)))
}

#[cfg(not(unix))]
fn passwd_user_home() -> Option<PathBuf> {
    None
}

/// Resolve user home directories from both `HOME` and `getpwuid(geteuid())` so Seatbelt
/// protects the real account home even when `HOME` was overridden in the environment.
pub(super) fn user_home_dirs() -> Vec<PathBuf> {
    let mut homes = Vec::new();
    if let Some(env_home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        let canon = canonical_path(Path::new(&env_home));
        if canon.is_absolute() {
            homes.push(canon);
        }
    }
    if let Some(pw_home) = passwd_user_home() {
        let canon = canonical_path(&pw_home);
        if canon.is_absolute() && !homes.contains(&canon) {
            homes.push(canon);
        }
    }
    homes
}

#[cfg(target_os = "macos")]
pub(super) fn ensure_protected_dirs() -> Result<(), String> {
    for user_home in user_home_dirs() {
        ensure_real_dir_chain(&user_home, &[".config"])?;
        ensure_real_dir_chain(&user_home, &[".local", "bin"])?;
        ensure_real_dir_chain(&user_home, &[".local", "state"])?;
        verify_real_dir_if_present(&user_home.join(".config/lastdb"))?;
        verify_real_dir_if_present(
            &user_home
                .join(".local/state")
                .join(disk_format::layout::APP_REGISTRY_CACHE_DIR),
        )?;
    }
    if let Some(xdg_cfg) = std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        let base = canonical_path(Path::new(&xdg_cfg));
        if base.is_absolute() {
            verify_real_dir_if_present(&base)?;
            verify_real_dir_if_present(&base.join("lastdb"))?;
        }
    }
    if let Some(xdg_state) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        let base = canonical_path(Path::new(&xdg_state));
        if base.is_absolute() {
            verify_real_dir_if_present(&base)?;
            verify_real_dir_if_present(&base.join(disk_format::layout::APP_REGISTRY_CACHE_DIR))?;
        }
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn verify_real_dir_if_present(path: &Path) -> Result<(), String> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(format!(
                    "protected sandbox path must be a real directory, not a symlink: {}",
                    path.display()
                ));
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!("cannot inspect {}: {err}", path.display())),
    }
}

#[cfg(target_os = "macos")]
fn ensure_real_dir_chain(base: &Path, segments: &[&str]) -> Result<(), String> {
    use std::io::ErrorKind;
    use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _};
    let euid = unsafe { libc::geteuid() };
    let base_meta = match std::fs::symlink_metadata(base) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(format!("cannot inspect {}: {err}", base.display())),
    };
    if base_meta.file_type().is_symlink() || !base_meta.is_dir() {
        return Err(format!(
            "protected sandbox parent must be a real directory, not a symlink: {}",
            base.display()
        ));
    }
    let can_create = base_meta.uid() == euid;
    let mut cur = base.to_path_buf();
    for seg in segments {
        cur.push(seg);
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return Err(format!(
                        "protected sandbox path must be a real directory, not a symlink: {}",
                        cur.display()
                    ));
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                if !can_create {
                    return Ok(());
                }
                match std::fs::DirBuilder::new().mode(0o700).create(&cur) {
                    Ok(()) => {}
                    Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                    Err(e) if e.kind() == ErrorKind::PermissionDenied => return Ok(()),
                    Err(e) => return Err(format!("cannot create {}: {e}", cur.display())),
                }
                let meta = std::fs::symlink_metadata(&cur)
                    .map_err(|e| format!("cannot inspect {}: {e}", cur.display()))?;
                if meta.file_type().is_symlink() || !meta.is_dir() {
                    return Err(format!(
                        "protected sandbox path must be a real directory, not a symlink: {}",
                        cur.display()
                    ));
                }
            }
            Err(err) => return Err(format!("cannot inspect {}: {err}", cur.display())),
        }
    }
    Ok(())
}

#[cfg(target_os = "macos")]
pub(super) fn quote(path: &Path) -> Result<String, String> {
    let text = validated_path_str(path)?;
    Ok(format!(
        "\"{}\"",
        text.replace('\\', "\\\\").replace('"', "\\\"")
    ))
}

#[cfg(target_os = "macos")]
pub(super) fn regex_escape_path(path: &Path) -> Result<String, String> {
    let text = validated_path_str(path)?;
    let mut out = String::with_capacity(text.len() + 8);
    for ch in text.chars() {
        if matches!(
            ch,
            '\\' | '.'
                | '+'
                | '*'
                | '?'
                | '('
                | ')'
                | '['
                | ']'
                | '{'
                | '}'
                | '^'
                | '$'
                | '|'
                | '"'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    Ok(out)
}

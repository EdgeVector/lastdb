//! Boot recovery-phrase emission, Spotlight opt-out, and `last_boot_error.txt`.

use std::fmt;
use std::io::{self, IsTerminal};
use std::path::Path;

pub const LAST_BOOT_ERROR_FILE: &str = disk_format::layout::LAST_BOOT_ERROR_FILE;

pub(super) fn emit_fresh_recovery_phrase(mnemonic: &str) {
    let suppress = std::env::var_os("CI").is_some()
        || std::env::var_os("LASTDB_SUPPRESS_RECOVERY_PHRASE").is_some();
    if io::stderr().is_terminal() && !suppress {
        eprint!(
            "\n=== LastDB recovery phrase (save this; view again with 'lastdb identity recovery-phrase') ===\n{mnemonic}\n=============================================================================================\nThis phrase is your account root: identity, content encryption, and HashKey blinding. Enabling cloud later reuses it — no re-encryption of field keys.\n"
        );
        tracing::info!("fresh identity generated; recovery phrase printed on stderr");
    } else {
        eprintln!(
            "=== LastDB recovery phrase generated (redacted; run 'lastdb identity recovery-phrase' in a terminal to view and save it) ==="
        );
        tracing::info!("fresh identity generated; recovery phrase redacted (CI/non-TTY)");
    }
}

/// Exclusive advisory lock on `<home>/lastdbd.lock`, held for the lifetime of one `lastdbd`
/// instance so a second daemon cannot clear `.shutdown_flush_ready` or touch the home.
pub struct HomeLock {
    _file: std::fs::File,
}

const HOME_LOCK_FILE: &str = disk_format::layout::HOME_LOCK_FILE;

/// Verify the existing home format (read-only), ensure `home` exists with private permissions
/// (`0700`), and acquire an exclusive non-blocking lock on `<home>/lastdbd.lock` before any boot
/// mutations run.
pub fn lock_home(home: &Path) -> Result<HomeLock, String> {
    super::owned::preflight_home(home)?;
    ensure_node_home(home)
        .map_err(|e| format!("failed to create node home {}: {e}", home.display()))?;
    let lock_path = home.join(HOME_LOCK_FILE);
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
        let f = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .mode(disk_format::layout::PRIVATE_FILE_MODE)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&lock_path)
            .map_err(|e| format!("failed to open {}: {e}", lock_path.display()))?;
        let _ = f.set_permissions(std::fs::Permissions::from_mode(
            disk_format::layout::PRIVATE_FILE_MODE,
        ));
        f
    };
    #[cfg(not(unix))]
    let file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|e| format!("failed to open {}: {e}", lock_path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd as _;
        // SAFETY: `file` owns a live descriptor for the duration of this `flock` call.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
                return Err(format!("another owner holds the home {}", home.display()));
            }
            return Err(format!("failed to lock {}: {err}", lock_path.display()));
        }
    }
    Ok(HomeLock { _file: file })
}

pub(super) fn ensure_node_home(home: &Path) -> io::Result<()> {
    std::fs::create_dir_all(home)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(
            home,
            std::fs::Permissions::from_mode(disk_format::layout::DIR_MODE),
        )?;
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        let m = home.join(disk_format::layout::METADATA_NEVER_INDEX_FILE);
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(disk_format::layout::PRIVATE_FILE_MODE)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&m)
        {
            Ok(_) => tracing::info!(path = %m.display(), "excluded node home from Spotlight"),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => {
                tracing::warn!(target: "lastdb_node::host", path = %m.display(), error = %e, "could not exclude node home from Spotlight");
            }
        }
    }
    Ok(())
}

pub(super) fn map_and_record_boot_error(
    home: &Path,
    existing: bool,
    err: impl fmt::Display,
) -> String {
    let raw = err.to_string();
    let lower = raw.to_ascii_lowercase();
    let keys =
        "aead|aes-gcm|decrypt|wrong encryption key|wrong master key|encryption error|undecryptable";
    let decrypt_err = keys.split('|').any(|n| lower.contains(n));
    let msg = if decrypt_err && raw.contains("cannot decrypt existing store") {
        raw
    } else if decrypt_err {
        format!("cannot decrypt existing store — wrong master key or incompatible build; refusing to start fresh: {raw}")
    } else if existing {
        format!(
            "cannot open existing store — refusing to start fresh over existing data at {}: {raw}",
            home.display()
        )
    } else {
        format!("core database boot failed: {raw}")
    };
    let line = format!("{}\n", msg.lines().next().unwrap_or(&msg));
    if let Err(e) =
        crate::profile::private_fs::write_private(&home.join(LAST_BOOT_ERROR_FILE), line.as_bytes())
    {
        tracing::warn!(target: "lastdbd::boot", error = %e, "failed to write last_boot_error.txt");
    }
    msg
}

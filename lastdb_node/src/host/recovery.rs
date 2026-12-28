//! Boot recovery-phrase emission, Spotlight opt-out, and `last_boot_error.txt`.

use std::fmt;
use std::io;
#[cfg(not(feature = "embedded"))]
use std::io::IsTerminal;
use std::path::Path;

pub const LAST_BOOT_ERROR_FILE: &str = disk_format::layout::LAST_BOOT_ERROR_FILE;

#[cfg(not(feature = "embedded"))]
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
        use os_compat::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
        let f = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .mode(disk_format::layout::PRIVATE_FILE_MODE)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&lock_path)
            .map_err(|e| format!("failed to open {}: {e}", lock_path.display()))?;
        let _ = os_compat::set_permissions(
            &f,
            std::fs::Permissions::from_mode(disk_format::layout::PRIVATE_FILE_MODE),
        );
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
        use os_compat::unix::io::AsRawFd as _;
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
        use os_compat::unix::fs::PermissionsExt as _;
        os_compat::set_path_permissions(
            home,
            std::fs::Permissions::from_mode(disk_format::layout::DIR_MODE),
        )?;
    }
    #[cfg(target_os = "macos")]
    {
        use os_compat::unix::fs::OpenOptionsExt as _;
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

/// Homes whose recovery phrase has not been confirmed.
///
/// The set holds paths, never the words. The words are derived from the
/// in-memory node seed when the host asks, and only until confirmation.
/// Nothing here is written to disk or to a log.
#[cfg(feature = "embedded")]
fn unconfirmed() -> &'static std::sync::Mutex<std::collections::HashSet<std::path::PathBuf>> {
    static SLOTS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashSet<std::path::PathBuf>>,
    > = std::sync::OnceLock::new();
    SLOTS.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
}

#[cfg(feature = "embedded")]
fn home_key(home: &Path) -> std::path::PathBuf {
    std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf())
}

/// Remember that `home` was just created, so its phrase can be shown.
#[cfg(feature = "embedded")]
pub(super) fn note_unconfirmed(home: &Path) {
    let mut slots = unconfirmed()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    slots.insert(home_key(home));
}

/// Drop any unconfirmed recovery-phrase state for `home` when its embedded node closes.
#[cfg(feature = "embedded")]
pub(crate) fn clear_unconfirmed(home: &Path) {
    unconfirmed()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(&home_key(home));
}

#[cfg(feature = "embedded")]
impl super::Host {
    /// The BIP39 phrase for a node this process just created, until it is confirmed.
    ///
    /// # Errors
    ///
    /// The node was not created in this process, or the phrase was confirmed.
    pub(crate) fn unconfirmed_recovery_phrase(&self) -> Result<String, String> {
        let pending = unconfirmed()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&home_key(&self.home));
        if !pending {
            return Err(
                "the recovery phrase is available only for a new node, until it is confirmed"
                    .into(),
            );
        }
        let seed = zeroize::Zeroizing::new(self.keypair.secret_key_bytes());
        let phrase = portable_formats::recovery::phrase(&seed);
        Ok(phrase.as_str().to_owned())
    }

    /// Forget the phrase. A later read fails, and the seed stays in the core.
    ///
    /// # Errors
    ///
    /// The phrase was already confirmed, or this node was not new.
    pub(crate) fn confirm_recovery_phrase(&self) -> Result<(), String> {
        let removed = unconfirmed()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&home_key(&self.home));
        if removed {
            Ok(())
        } else {
            Err("the recovery phrase is already confirmed".into())
        }
    }
}

impl super::Host {
    /// The relay URL for this host: its per-host override first, then env/saved credentials.
    #[must_use]
    pub(crate) fn relay_base_url(&self) -> Option<String> {
        if self.direct_r2 {
            return None;
        }
        self.relay_url_override
            .clone()
            .or_else(|| crate::cloud::relay_base_url(&self.home))
    }

    /// Whether a database that opens now captures its writes. A daemon without an account sends
    /// nothing, so it keeps no spool; it restarts when it connects. An embedded node does not
    /// restart on connect, so in Direct Sync it captures from its first write.
    pub(crate) fn sends_spool(&self) -> bool {
        let connected = || crate::cloud::relay_base_url(&self.home).is_some();
        self.relay_base_url().is_some()
            || (self.direct_r2 && (cfg!(feature = "embedded") || connected()))
    }

    /// True when this host targets a local loopback development relay via its own override
    /// or `LASTDB_DEV_LOCAL_RELAY=1`.
    #[must_use]
    pub(crate) fn is_local_dev_relay(&self) -> bool {
        self.relay_url_override
            .as_deref()
            .is_some_and(crate::cloud::is_loopback_http_url)
            || crate::cloud::local_development_relay()
    }
}

fn configured_home() -> Result<Option<std::path::PathBuf>, String> {
    use crate::profile::paths;
    let path = if let Some(p) = std::env::var_os("LASTDBD_SERVICE_HOME_CONFIG") {
        std::path::PathBuf::from(p)
    } else {
        let sub = if cfg!(target_os = "macos") {
            "Library/Application Support/LastDB/lastdbd-service-home"
        } else {
            ".config/lastdb/lastdbd-service-home"
        };
        let h = std::env::var_os("HOME")
            .ok_or("Cannot locate lastdb admin service-home config: HOME is not set")?;
        std::path::PathBuf::from(h).join(sub)
    };
    let raw = match std::fs::read_to_string(&path) {
        Ok(r) if r.trim().is_empty() => return Ok(None),
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(format!(
                "Failed to read lastdb admin service-home config {}: {e}",
                path.display()
            ));
        }
    };
    let home = paths::expand_tilde_path(raw.trim())?;
    if !home.is_absolute() {
        return Err(format!(
            "lastdbd service home must be absolute after ~ expansion (got {})",
            home.display()
        ));
    }
    let primary =
        std::env::var_os("HOME").map(|h| std::path::PathBuf::from(h).join(paths::LASTDB_DIR));
    if let Some(p) = primary.filter(|p| p.is_dir()) {
        let canon = std::fs::canonicalize(&p).unwrap_or(p);
        if std::fs::canonicalize(&home).unwrap_or_else(|_| home.clone()) == canon {
            return Err(format!(
                "Refusing to configure lastdbd service home as the primary live database home {}. Choose a separate directory for a second node.",
                canon.display()
            ));
        }
    }
    Ok(Some(home))
}

pub fn resolve_home(data_dir: Option<std::path::PathBuf>) -> Result<std::path::PathBuf, String> {
    match data_dir {
        Some(dir) => crate::profile::paths::expand_tilde_path(dir),
        None if std::env::var_os(crate::profile::paths::LASTDB_HOME_ENV).is_some() => {
            crate::profile::paths::folddb_home()
        }
        None => configured_home()?.map_or_else(crate::profile::paths::folddb_home, Ok),
    }
}

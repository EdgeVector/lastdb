//! Cross-environment endpoint registry, home path helpers, and private-file I/O.

use base64::Engine as _;
use sha2::{Digest, Sha256};

mod dev_endpoints;

pub const IDENTITY_KEY_FILE: &str = disk_format::layout::IDENTITY_KEY_FILE;

pub fn user_hash_from_pubkey(pubkey_b64: &str) -> Result<String, String> {
    let raw = base64::engine::general_purpose::STANDARD
        .decode(pubkey_b64)
        .map_err(|e| format!("node public key is not valid base64: {e}"))?;
    Ok(fold_db::hex::hex_lower(&Sha256::digest(&raw)[..16]))
}

fn valid_label(value: &str, max_len: usize) -> bool {
    (1..=max_len).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

#[must_use]
pub(crate) fn valid_label_64(value: &str) -> bool {
    valid_label(value, 64)
}

#[must_use]
pub fn valid_database_name(name: &str) -> bool {
    valid_label_64(name)
        && !name.eq_ignore_ascii_case("personal")
        && uuid::Uuid::parse_str(name).is_err()
}

pub mod private_fs {
    mod flush;

    use flush::{sync_file, sync_folder};
    pub(crate) use flush::{touch_marker, Flush};
    use std::fs::{self, OpenOptions};
    use std::io::{self, Read, Write};
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    use std::path::Path;

    pub fn read_file_limited(
        path: &Path,
        limit: usize,
        require_private_mode: bool,
    ) -> io::Result<Option<Vec<u8>>> {
        let metadata = match fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if !metadata.is_file()
            || (require_private_mode && metadata.permissions().mode() & 0o077 != 0)
            || metadata.len() > limit as u64
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "private file must be a bounded regular file",
            ));
        }
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let mut bytes = Vec::new();
        file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "private file exceeds its size limit",
            ));
        }
        Ok(Some(bytes))
    }

    pub(crate) fn read_limited(path: &Path, limit: usize) -> io::Result<Option<Vec<u8>>> {
        read_file_limited(path, limit, true)
    }

    /// Write `bytes` to `path` with mode 0600 through a temporary file and a rename, and
    /// flush it to the medium.
    pub fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
        write_private_with(path, bytes, Flush::Full)
    }

    /// [`write_private`] that waits for the drive only as far as `flush` says.
    pub(crate) fn write_private_with(path: &Path, bytes: &[u8], flush: Flush) -> io::Result<()> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let temporary = parent.join(format!(".{}.tmp", uuid::Uuid::new_v4()));
        let write = (|| -> io::Result<()> {
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&temporary)?;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
            file.write_all(bytes)?;
            sync_file(&file, flush)
        })();
        if let Err(error) = write {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        if let Err(error) = fs::rename(&temporary, path) {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        sync_folder(parent, flush)
    }

    /// Remove the private file `path` and flush its folder to the medium.
    pub(crate) fn remove_private(path: &Path) -> io::Result<()> {
        remove_private_with(path, Flush::Full)
    }

    /// [`remove_private`] that waits for the drive only as far as `flush` says.
    pub(crate) fn remove_private_with(path: &Path, flush: Flush) -> io::Result<()> {
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => {
                fs::remove_file(path)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "private file must be a regular file",
                ));
            }
        }
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        sync_folder(parent, flush)
    }
}

pub mod endpoints {
    use std::sync::OnceLock;

    pub(super) mod gen {
        include!(concat!(env!("OUT_DIR"), "/environments_generated.rs"));
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    pub enum Environment {
        Dev,
        Prod,
    }

    static EXPLICIT_ENV: OnceLock<Option<Environment>> = OnceLock::new();
    static HOME_ENV: OnceLock<Environment> = OnceLock::new();

    #[must_use]
    pub fn dev_configuration_error() -> Option<&'static str> {
        super::dev_endpoints::rejection()
    }

    #[must_use]
    pub fn registry_index_url_for(env: Environment) -> &'static str {
        match env {
            Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.registry_index),
            Environment::Prod => gen::PROD_REGISTRY_INDEX,
        }
    }

    #[must_use]
    pub fn node_index_url_for(env: Environment) -> &'static str {
        match env {
            Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.node_index),
            Environment::Prod => gen::PROD_NODE_INDEX,
        }
    }

    #[must_use]
    pub fn node_release_keys_for(env: Environment) -> &'static [&'static str] {
        match env {
            Environment::Dev => super::dev_endpoints::get().map_or(&[], |d| d.node_release_keys),
            Environment::Prod => gen::PROD_NODE_RELEASE_KEYS,
        }
    }

    #[must_use]
    pub fn registry_api_url_for(env: Environment) -> &'static str {
        match env {
            Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.registry_api),
            Environment::Prod => gen::PROD_REGISTRY_API,
        }
    }

    #[must_use]
    pub fn registry_list_key_for(env: Environment) -> &'static str {
        match env {
            Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.registry_list_key),
            Environment::Prod => gen::PROD_REGISTRY_LIST_KEY,
        }
    }

    pub fn set_home_environment(env: Environment) -> bool {
        *HOME_ENV.get_or_init(|| env) == env
    }

    fn matches_base(configured: &str, url: &str) -> bool {
        let base = configured.trim_end_matches('/');
        !base.is_empty() && base == url
    }

    #[must_use]
    pub(crate) fn environment_for_exemem_api_url(api_url: &str) -> Option<Environment> {
        let url = api_url.trim().trim_end_matches('/');
        (!url.is_empty())
            .then(|| {
                [Environment::Prod, Environment::Dev]
                    .into_iter()
                    .find(|e| matches_base(exemem_api_url_for(*e), url))
            })
            .flatten()
    }

    #[must_use]
    pub fn environment_for_registry_api_url(api_url: &str) -> Option<Environment> {
        let url = api_url.trim().trim_end_matches('/');
        (!url.is_empty())
            .then(|| {
                [Environment::Prod, Environment::Dev]
                    .into_iter()
                    .find(|e| matches_base(registry_api_url_for(*e), url))
            })
            .flatten()
    }

    #[must_use]
    pub fn private_list_prefix_for(index_url: &str) -> Option<(Environment, &str)> {
        let url = index_url.trim().trim_end_matches('/');
        for env in [Environment::Prod, Environment::Dev] {
            let base = registry_index_url_for(env).trim_end_matches('/');
            if base.is_empty() {
                continue;
            }
            let Some(prefix) = url
                .strip_prefix(base)
                .and_then(|s| s.strip_prefix("/private/"))
            else {
                continue;
            };
            if prefix.len() == 32
                && prefix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Some((env, prefix));
            }
        }
        None
    }

    #[must_use]
    pub fn environment_for_registry_index_url(index_url: &str) -> Option<Environment> {
        let url = index_url.trim().trim_end_matches('/');
        if url.is_empty() {
            return None;
        }
        [Environment::Prod, Environment::Dev]
            .into_iter()
            .find(|e| matches_base(registry_index_url_for(*e), url))
            .or_else(|| private_list_prefix_for(url).map(|(env, _)| env))
    }

    impl Environment {
        #[must_use]
        pub fn explicit_from_env() -> Option<Self> {
            *EXPLICIT_ENV.get_or_init(|| {
                let non_empty = |name| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
                let Some(raw) = non_empty("LASTDB_ENV").or_else(|| non_empty("EXEMEM_ENV")) else {
                    tracing::info!(
                        "LASTDB_ENV/EXEMEM_ENV not set; using pinned home env or build default ({})",
                        Self::build_default()
                    );
                    return None;
                };
                if let Ok(env) = Self::try_from_str(raw.trim()) {
                    Some(env)
                } else {
                    tracing::error!(
                        "LASTDB_ENV/EXEMEM_ENV has an unrecognized value; ignoring override"
                    );
                    None
                }
            })
        }

        /// Release-list environment for `lastdb upgrade` and `lastdb service`. Reads only
        /// `LASTDB_ENV` (never generic `ENVIRONMENT`, `EXEMEM_ENV`, or the home cloud env)
        /// and fails closed on any unrecognized value instead of falling back to `dev`.
        pub fn for_upgrade() -> Result<Self, String> {
            let Some(raw) = std::env::var("LASTDB_ENV")
                .ok()
                .filter(|v| !v.trim().is_empty())
            else {
                return Ok(Self::Prod);
            };
            Self::try_from_str(raw.trim()).map_err(|_| {
                format!(
                    "LASTDB_ENV has unrecognized value '{}'; expected 'prod' or 'dev'",
                    raw.trim()
                )
            })
        }

        #[must_use]
        pub fn from_env_or_prod() -> Self {
            Self::explicit_from_env()
                .or_else(|| HOME_ENV.get().copied())
                .unwrap_or(Self::Prod)
        }

        const fn build_default() -> Self {
            if cfg!(debug_assertions) {
                Self::Dev
            } else {
                Self::Prod
            }
        }

        pub fn try_from_str(raw: &str) -> Result<Self, &'static str> {
            match raw {
                "prod" | "production" => Ok(Self::Prod),
                "dev" | "development" => Ok(Self::Dev),
                _ => Err("unknown environment"),
            }
        }

        pub const fn as_str(self) -> &'static str {
            match self {
                Self::Dev => "dev",
                Self::Prod => "prod",
            }
        }
    }

    impl std::fmt::Display for Environment {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.as_str())
        }
    }

    #[must_use]
    pub fn exemem_api_url_for(env: Environment) -> &'static str {
        match env {
            Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.exemem_api),
            Environment::Prod => gen::PROD_EXEMEM_API,
        }
    }

    #[must_use]
    pub fn mailbox_origin_for(env: Environment) -> &'static str {
        match env {
            Environment::Dev => super::dev_endpoints::get().map_or("", |d| d.mailbox_origin),
            Environment::Prod => gen::PROD_MAILBOX_ORIGIN,
        }
    }
}

pub mod paths {
    use std::path::{Path, PathBuf};

    pub(crate) const LASTDB_DIR: &str = ".lastdb";
    pub(crate) const LASTDB_HOME_ENV: &str = "LASTDB_HOME";

    pub(crate) fn folddb_home() -> Result<PathBuf, String> {
        if let Ok(home) = std::env::var(LASTDB_HOME_ENV) {
            return expand_tilde_path(&home);
        }
        std::env::home_dir()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|h| h.join(LASTDB_DIR))
            .ok_or_else(|| "Cannot determine home directory".into())
    }

    pub fn expand_tilde_path(path: impl AsRef<Path>) -> Result<PathBuf, String> {
        let p = path.as_ref();
        if let Some(raw) = p.to_str().filter(|r| *r == "~" || r.starts_with("~/")) {
            let home = std::env::var("HOME").map_err(|_| {
                format!("Cannot expand ~ in path \"{raw}\": HOME environment variable not set")
            })?;
            return Ok(if let Some(rest) = raw.strip_prefix("~/") {
                PathBuf::from(home).join(rest)
            } else {
                PathBuf::from(home)
            });
        }
        Ok(p.to_path_buf())
    }
}

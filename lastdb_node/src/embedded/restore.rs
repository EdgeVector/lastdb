//! Restore a fresh home from a recovery phrase, and read this home's device id.
//!
//! The phrase is parsed and then wiped. The destination receives `identity.key`
//! and nothing else from the source: the restore mints its own device id and
//! does not copy a stream.

use std::path::{Path, PathBuf};

use zeroize::Zeroizing;

use super::{run_on_worker, runtime, Node};

/// Restore `database_ids` into a fresh `destination`, the way
/// `lastdb cloud restore --recovery-phrase-stdin --into <home> --database <id>`
/// does. The default database is included. The phrase is not logged.
///
/// # Errors
///
/// The phrase is not a 32-byte BIP39 phrase, `destination` is empty or already
/// exists, `relay_url` is invalid, or the relay has nothing to restore. A
/// failed attempt leaves `destination` untouched so the caller can retry it.
pub fn restore_from_recovery_phrase(
    phrase: String,
    destination: &Path,
    relay_url: &str,
    database_ids: &[String],
) -> Result<(), String> {
    let phrase = Zeroizing::new(phrase);
    if destination.as_os_str().is_empty() {
        return Err("destination is empty".into());
    }
    let relay_url = crate::cloud::validate_relay_url(relay_url)?;
    let seed = Zeroizing::new(crate::cloud::seed_from_phrase(&phrase)?);
    let named = super::enrollment::cloud_environment(Some(&relay_url));
    if let Some(environment) = named.filter(|_| database_ids.is_empty()) {
        use crate::log_sync::direct_r2::{auto, require_environment};
        if environment == crate::profile::endpoints::Environment::Dev {
            auto::prepare_restore_environment(destination, true);
        } else {
            crate::profile::endpoints::set_home_environment(environment);
        }
        if require_environment() == Ok(environment) {
            let rt = runtime()?;
            let probe = seed.clone();
            let found = run_on_worker(
                &rt,
                async move { auto::has_restore_inventory(&probe).await },
            )?;
            if found {
                let origin = crate::log_sync::direct_r2::read_origin()?;
                return super::direct_r2::restore_from_recovery_phrase(
                    phrase.to_string(),
                    destination,
                    &origin,
                );
            }
        }
    }
    drop(phrase);
    let staged = Staged::with_identity(destination, &seed)?;
    let rt = runtime()?;
    let staged_path = staged.path.clone();
    let ids = database_ids.to_vec();
    run_on_worker(&rt, async move {
        crate::log_sync::restore_databases(&staged_path, &seed, &relay_url, &ids)
            .await
            .map(|_| ())
    })?;
    // The stage started empty, so this id is new. A relay is not required:
    // the file is written here when the restore did not already write one.
    crate::device_identity::device_id(staged.path())?;
    staged.publish(destination)
}

/// A disposable home. Drop removes it unless `publish` already renamed it
/// onto the destination.
pub(super) struct Staged {
    path: PathBuf,
    inode: crate::offline_home::DirInode,
}

impl Staged {
    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn publish(self, destination: &Path) -> Result<(), String> {
        self.publish_inner(destination)
    }

    /// Stage a fresh home and write `identity.key` from `seed`.
    pub(super) fn with_identity(
        destination: &Path,
        seed: &Zeroizing<[u8; 32]>,
    ) -> Result<Self, String> {
        let staged = Self::create(destination)?;
        let key = staged.path.join(crate::profile::IDENTITY_KEY_FILE);
        crate::profile::private_fs::write_private(&key, seed.as_ref())
            .map_err(|error| format!("the restored identity could not be written: {error}"))?;
        Ok(staged)
    }

    fn create(destination: &Path) -> Result<Self, String> {
        if destination.as_os_str().is_empty() {
            return Err("destination is empty".into());
        }
        if destination.exists() {
            return Err("a restore needs a fresh home".into());
        }
        let parent = destination
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        if !parent.exists() {
            std::fs::create_dir_all(parent).map_err(|error| {
                format!("the restore parent directory could not be created: {error}")
            })?;
        }
        let path = parent.join(format!(".lastdb-restore-{}", uuid::Uuid::new_v4()));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use os_compat::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        builder
            .create(&path)
            .map_err(|error| format!("the staged home could not be created: {error}"))?;
        let inode =
            crate::offline_home::DirInode::of_dir(&path).map_err(|error| error.to_string())?;
        Ok(Self { path, inode })
    }

    fn publish_inner(self, destination: &Path) -> Result<(), String> {
        if !self.inode.matches_dir(&self.path) {
            return Err("the staged recovery home changed".into());
        }
        std::fs::File::open(&self.path)
            .and_then(|file| file.sync_all())
            .map_err(|error| format!("cannot sync the staged recovery home: {error}"))?;
        rustix::fs::renameat_with(
            rustix::fs::CWD,
            &self.path,
            rustix::fs::CWD,
            destination,
            rustix::fs::RenameFlags::NOREPLACE,
        )
        .map_err(|error| format!("cannot publish the recovered home: {error}"))?;
        if let Some(parent) = destination
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::File::open(parent)
                .and_then(|file| file.sync_all())
                .map_err(|error| format!("cannot sync the recovered home parent: {error}"))?;
        }
        Ok(())
    }
}

/// Stage a fresh home with `identity.key` for a direct-R2 restore.
pub(super) fn stage_with_identity(
    destination: &Path,
    seed: &Zeroizing<[u8; 32]>,
) -> Result<Staged, String> {
    Staged::with_identity(destination, seed)
}

impl Drop for Staged {
    fn drop(&mut self) {
        self.inode.remove_dir_if_owned(&self.path);
    }
}

impl Node {
    /// The device id of this home, as 64 lowercase hex characters.
    ///
    /// A home that does not have one yet gets a new random id, written to
    /// `log-sync/device-id`. That write does not need a relay. A phrase
    /// restore does not copy this id.
    ///
    /// # Errors
    ///
    /// The id could not be read or written.
    pub fn device_id(&self) -> Result<String, String> {
        Ok(crate::device_identity::device_id(self.home())?.to_string())
    }

    /// This node's public key, 64 lowercase hex characters: the key that signs
    /// its log entries and that a Reaction range names.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn node_key(&self) -> Result<String, String> {
        self.with_host(|host| {
            Ok(mutation_log::NodeKey::from_bytes(host.keypair.public_key_bytes()).to_hex())
        })
    }

    /// True when an open database still has spool entries the relay has not
    /// acked. A phone can keep an invitation pending until publication.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn spool_pending(&self) -> Result<bool, String> {
        self.with_host(|host| {
            for database in host.databases.all() {
                let status = database.store.db_ops().native_runtime().accepted_status();
                if status.head != status.acked {
                    return Ok(true);
                }
            }
            Ok(false)
        })
    }
}

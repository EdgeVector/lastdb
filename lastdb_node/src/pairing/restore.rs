//! The databases of a paired device: a copy of what the owner published.
//!
//! A paired device is another device of the same owner. It starts from the owner's published
//! snapshots and what was written after them, as a restore from the recovery phrase does. The
//! copy is built in a folder of the home and moved into place once it is complete.

use std::path::{Path, PathBuf};

use lastdb_cloud_api::scalar::AccountId;
use zeroize::Zeroizing;

use crate::host::R2_MODE;
use crate::log_sync::direct_r2::{mark_restored_home, restore_dev_owner};
use crate::profile::endpoints::{set_home_environment, Environment};
use disk_format::layout::{
    DATABASES_DIR, IDENTITY_KEY_FILE, LOG_SYNC_DEVICE_FILE, LOG_SYNC_DIR, LOG_SYNC_DISABLED_FILE,
    LOG_SYNC_WAKE_FILE,
};

/// The folder of the home that the copy is built in.
const FOLDER: &str = ".pairing-restore";
/// What the names of the files and folders of Direct Sync start with.
const DIRECT_SYNC: &str = "direct-r2";

/// A complete copy that is not in place yet. Dropping it removes what is left of it.
pub(super) struct Restored {
    folder: PathBuf,
    /// The databases the owner published.
    pub(super) databases: Vec<String>,
}

impl Drop for Restored {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

/// Copy every database that the owner of `seed` published.
pub(super) async fn copy(
    home: &Path,
    seed: &Zeroizing<[u8; 32]>,
    account: &str,
) -> Result<Restored, String> {
    if Environment::from_env_or_pinned().is_none() {
        set_home_environment(super::transfer::mailbox_environment(home)?);
    }
    let account = AccountId::try_from(account.to_owned()).map_err(|_| super::INVALID)?;
    let folder = home.join(FOLDER);
    remove(&folder)?;
    let mut restored = Restored {
        folder: folder.clone(),
        databases: Vec::new(),
    };
    let seed = seed.clone();
    // A restore opens stores, which needs the stack of the node's own workers. The caller may
    // be the only thread of its runtime.
    let (done, ended) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let ran = crate::worker::runtime().and_then(|rt| {
            crate::worker::run_on_worker(&rt, async move { build(&folder, &seed, account).await })
        });
        let _ = done.send(ran);
    });
    restored.databases = ended
        .await
        .map_err(|_| "the copy of the owner's databases stopped".to_owned())?
        .map_err(|error| {
            format!("cannot copy the databases the other device published: {error}")
        })?;
    Ok(restored)
}

async fn build(
    folder: &Path,
    seed: &Zeroizing<[u8; 32]>,
    account: AccountId,
) -> Result<Vec<String>, String> {
    let _lock = crate::host::lock_home(folder)?;
    crate::profile::private_fs::write_private(&folder.join(IDENTITY_KEY_FILE), seed.as_ref())
        .map_err(|error| format!("the identity could not be written: {error}"))?;
    let (_, restored) = restore_dev_owner(folder, seed, account).await?;
    mark_restored_home(folder)?;
    Ok(restored.into_iter().map(|row| row.database).collect())
}

impl Restored {
    /// The stream id of the paired device. It is new: two devices never write one stream.
    pub(super) fn device_id(&self) -> Result<mutation_log::StreamId, String> {
        crate::device_identity::device_id(&self.folder)
    }

    /// Put the copy in the place of the untouched databases of `home`. The caller holds the
    /// lock of the home.
    pub(super) fn install(self, home: &Path) -> Result<(), String> {
        // Without its marker, a home that stopped half way is not taken for a complete one.
        remove(&home.join(R2_MODE))?;
        for name in names(home)? {
            if name.starts_with(DIRECT_SYNC) || name == DATABASES_DIR {
                remove(&home.join(name))?;
            }
        }
        let (from, to) = (self.folder.join(LOG_SYNC_DIR), home.join(LOG_SYNC_DIR));
        // The pairing session and the switches of the home stay.
        for name in names(&to)? {
            if name == LOG_SYNC_DEVICE_FILE || mutation_log::DatabaseId::from_hex(&name).is_ok() {
                remove(&to.join(name))?;
            }
        }
        for name in names(&from)? {
            if name != LOG_SYNC_WAKE_FILE && name != LOG_SYNC_DISABLED_FILE {
                rename(&from.join(&name), &to.join(&name))?;
            }
        }
        for name in names(&self.folder)? {
            if (name.starts_with(DIRECT_SYNC) && name != R2_MODE) || name == DATABASES_DIR {
                rename(&self.folder.join(&name), &home.join(&name))?;
            }
        }
        rename(&self.folder.join(R2_MODE), &home.join(R2_MODE))?;
        std::fs::File::open(home)
            .and_then(|folder| folder.sync_all())
            .map_err(|error| failed(&error))
    }
}

fn failed(error: &std::io::Error) -> String {
    format!("the copied databases could not be put in place: {error}")
}

fn rename(from: &Path, to: &Path) -> Result<(), String> {
    std::fs::rename(from, to).map_err(|error| failed(&error))
}

/// Remove a file or a folder. Nothing there is not an error.
fn remove(path: &Path) -> Result<(), String> {
    let removed = match path.symlink_metadata() {
        Ok(held) if held.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    };
    removed.map_err(|error| failed(&error))
}

/// The names in a folder of the home. LastDB gives each of its files a name that is text.
fn names(folder: &Path) -> Result<Vec<String>, String> {
    std::fs::read_dir(folder)
        .map_err(|error| failed(&error))?
        .filter_map(|entry| match entry {
            Ok(entry) => entry.file_name().into_string().ok().map(Ok),
            Err(error) => Some(Err(failed(&error))),
        })
        .collect()
}

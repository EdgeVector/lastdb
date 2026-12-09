//! Restore a fresh home from a recovery phrase, and read this home's device id.
//!
//! The phrase is parsed and then wiped. The destination receives `identity.key`
//! and nothing else from the source: the restore mints its own device id and
//! does not copy a stream.

use std::path::Path;

use zeroize::Zeroize;

use super::Node;

/// Restore `database_ids` into a fresh `destination`, the way
/// `lastdb backup restore --recovery-phrase-stdin --into <home> --database <id>`
/// does. The default database is included. The phrase is not logged.
///
/// # Errors
///
/// The phrase is not a 32-byte BIP39 phrase, `destination` already holds a
/// database, or the relay has nothing to restore.
pub fn restore_from_recovery_phrase(
    mut phrase: String,
    destination: &Path,
    relay_url: &str,
    database_ids: &[String],
) -> Result<(), String> {
    let seed = match crate::cloud::seed_from_phrase(&phrase) {
        Ok(seed) => {
            phrase.zeroize();
            zeroize::Zeroizing::new(seed)
        }
        Err(error) => {
            phrase.zeroize();
            return Err(error);
        }
    };
    prepare_home(destination)?;
    let key = destination.join(crate::profile::IDENTITY_KEY_FILE);
    crate::profile::private_fs::write_private(&key, seed.as_ref())
        .map_err(|error| format!("the restored identity could not be written: {error}"))?;
    let runtime = runtime()?;
    runtime.block_on(crate::log_sync::restore_databases(
        destination,
        seed.as_ref(),
        relay_url,
        database_ids,
    ))?;
    Ok(())
}

fn prepare_home(destination: &Path) -> Result<(), String> {
    match std::fs::read_dir(destination) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                Err("a restore needs a fresh home".into())
            } else {
                Ok(())
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(destination).map_err(|error| error.to_string())
        }
        Err(error) => Err(error.to_string()),
    }
}

fn runtime() -> Result<tokio::runtime::Runtime, String> {
    let stack = fold_db::env_flag::var_or("RUST_MIN_STACK", 0usize).max(64 * 1024 * 1024);
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(stack)
        .build()
        .map_err(|error| format!("tokio runtime construction failed: {error}"))
}

impl Node {
    /// The device id of this home, as 64 lowercase hex characters.
    ///
    /// A home that does not have one yet gets a new random id. A phrase
    /// restore does not copy this id.
    ///
    /// # Errors
    ///
    /// The id could not be read or written.
    pub fn device_id(&self) -> Result<String, String> {
        Ok(crate::device_identity::device_id(self.home())?.to_string())
    }

    /// True when an open database still has spool entries the relay has not
    /// acked. The proof uses this. It is not part of the phone API.
    ///
    /// # Errors
    ///
    /// The node is closed.
    pub fn spool_pending(&self) -> Result<bool, String> {
        let host = self.current()?;
        for database in host.databases.all() {
            let status = database.store.db_ops().native_runtime().accepted_status();
            if status.head != status.acked {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

//! Thin FFI for an in-process LastDB node.
//!
//! Swift (and other UniFFI targets) call [`Node`]. The shipping macOS and
//! Linux daemon is a different binary and does not link this crate.
//!
//! Phone pairing is compiled with the `embedded` feature and still requires
//! `LASTDB_PAIRING=1`. It calls `lastdb_node::pairing` and returns the node
//! seed to the host instead of writing `identity.key`.

use std::sync::Arc;

#[cfg(feature = "embedded")]
mod pairing;
#[cfg(feature = "embedded")]
mod social;
#[cfg(feature = "embedded")]
pub use pairing::{
    pairing_cancel, pairing_commit, pairing_poll, pairing_start, PairingImported, PairingPreview,
};
#[cfg(feature = "embedded")]
pub use social::{
    restore_from_recovery_phrase, AttachedBytes, DatabaseInfo, RecordAddress, RecordWrite,
    StoredRecord,
};

uniffi::setup_scaffolding!();

/// One open node home.
#[derive(uniffi::Object)]
pub struct Node {
    inner: lastdb_node::embedded::Node,
}

#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum FfiError {
    #[error("{message}")]
    Node { message: String },
}

impl FfiError {
    pub(crate) fn node(message: impl Into<String>) -> Self {
        Self::Node {
            message: message.into(),
        }
    }
}

#[uniffi::export]
impl Node {
    /// Open the node at `data_dir`.
    ///
    /// `relay_url`, when set, is this process's `LASTDB_RELAY_URL`. An empty
    /// string leaves the environment alone. A loopback URL also sets
    /// `LASTDB_DEV_LOCAL_RELAY` so the node treats it as its own relay.
    ///
    /// # Errors
    ///
    /// The home could not be opened.
    #[uniffi::constructor]
    pub fn open(data_dir: String, relay_url: Option<String>) -> Result<Arc<Self>, FfiError> {
        if let Some(url) = relay_url.filter(|url| !url.is_empty()) {
            apply_relay_url(&url);
        }
        let inner = lastdb_node::embedded::Node::open(data_dir).map_err(FfiError::node)?;
        Ok(Arc::new(Self { inner }))
    }

    /// One sync turn. An embedded build that fell behind catches up in this
    /// process before returning.
    ///
    /// # Errors
    ///
    /// The node is closed, or catch-up could not reopen the store.
    pub fn sync_tick(&self) -> Result<(), FfiError> {
        self.inner.sync_tick().map_err(FfiError::node)
    }

    /// Store `body` at `key` in the app namespace `{namespace}/Item`.
    ///
    /// # Errors
    ///
    /// The namespace or the write was refused.
    pub fn put(&self, namespace: &str, key: &str, body: &str) -> Result<(), FfiError> {
        self.inner.put(namespace, key, body).map_err(FfiError::node)
    }

    /// The body at `key`, or none when that key holds no live record.
    ///
    /// # Errors
    ///
    /// The namespace or the read was refused.
    pub fn get(&self, namespace: &str, key: &str) -> Result<Option<String>, FfiError> {
        self.inner.get(namespace, key).map_err(FfiError::node)
    }

    /// Primary keys in the app namespace, up to 4096.
    ///
    /// # Errors
    ///
    /// The namespace was refused, or it holds more keys than the list returns.
    pub fn list(&self, namespace: &str) -> Result<Vec<String>, FfiError> {
        self.inner.list(namespace).map_err(FfiError::node)
    }

    /// Close the store, open it again, and replay from the relay. Embedded
    /// builds only. This does not replace the process.
    ///
    /// # Errors
    ///
    /// This build is not embedded, or the store could not be reopened.
    pub fn catch_up_in_process(&self) -> Result<(), FfiError> {
        self.inner.catch_up_in_process().map_err(FfiError::node)
    }
}

/// Open with a seed the host stored. A separate export so the constructor
/// is absent unless this crate's `embedded` feature is on. A `cfg` on a
/// method inside the impl above is dropped by the UniFFI export, which then
/// looks up `Node::open_with_seed` on a build that does not have it.
#[cfg(feature = "embedded")]
#[uniffi::export]
impl Node {
    /// Open the node with a seed the host stored.
    ///
    /// `seed` is the 32 bytes [`pairing_commit`] returned. This does not write
    /// `identity.key`. `relay_url` is applied the same way as [`open`].
    ///
    /// # Errors
    ///
    /// The seed is not 32 bytes, or the home could not be opened.
    #[uniffi::constructor]
    pub fn open_with_seed(
        data_dir: String,
        relay_url: Option<String>,
        seed: Vec<u8>,
    ) -> Result<Arc<Self>, FfiError> {
        if let Some(url) = relay_url.filter(|url| !url.is_empty()) {
            apply_relay_url(&url);
        }
        let inner =
            lastdb_node::embedded::Node::open_with_seed(data_dir, seed).map_err(FfiError::node)?;
        Ok(Arc::new(Self { inner }))
    }
}

impl Node {
    /// Leave the behind mark without re-exec. The proof calls this. It is not
    /// part of the UniFFI surface.
    ///
    /// # Errors
    ///
    /// This build is not embedded, or the node is closed.
    pub fn force_fall_behind(&self) -> Result<(), FfiError> {
        self.inner.force_fall_behind().map_err(FfiError::node)
    }

    /// Restore a second device of this home from `relay_url` into `destination`.
    /// The proof calls this. It is not part of the UniFFI surface.
    ///
    /// # Errors
    ///
    /// This build is not embedded, or the relay holds nothing to restore.
    #[cfg(feature = "embedded")]
    pub fn restore_peer(
        &self,
        destination: &std::path::Path,
        relay_url: &str,
    ) -> Result<(), FfiError> {
        self.inner
            .restore_peer(destination, relay_url)
            .map_err(FfiError::node)
    }

    /// Publish a snapshot and sweep the log it covers. The proof calls this.
    /// It is not part of the UniFFI surface.
    ///
    /// # Errors
    ///
    /// This build is not embedded, or the sweep did not finish.
    #[cfg(feature = "embedded")]
    pub fn publish_snapshot_and_sweep(&self) -> Result<(), FfiError> {
        self.inner
            .publish_snapshot_and_sweep()
            .map_err(FfiError::node)
    }
}

fn apply_relay_url(url: &str) {
    std::env::set_var("LASTDB_RELAY_URL", url);
    let loopback = url.starts_with("http://127.0.0.1:") || url.starts_with("http://localhost:");
    if loopback {
        std::env::set_var("LASTDB_DEV_LOCAL_RELAY", "1");
    }
}

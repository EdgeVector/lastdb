//! Thin FFI for an in-process LastDB node.
//!
//! Swift (and other UniFFI targets) call [`Node`]. The shipping macOS and
//! Linux daemon is a different binary and does not link this crate.
//!
//! Phone pairing is compiled with the `embedded` feature. Scanning the node's QR
//! code needs no flag; a phone-shown code (`pairing_start`) still requires
//! `LASTDB_PAIRING=1`. It calls `lastdb_node::pairing` and returns the node
//! seed to the host instead of writing `identity.key`.

use std::sync::Arc;

mod direct_r2;
#[cfg(feature = "embedded")]
mod pairing;
// The browser build's calls. They are not part of the UniFFI surface.
#[cfg(all(feature = "embedded", target_os = "wasi"))]
mod page;
#[cfg(feature = "embedded")]
mod share;
#[cfg(feature = "embedded")]
mod social;
pub use direct_r2::{restore_from_recovery_phrase_direct_r2, DirectR2DevConfig};
#[cfg(feature = "embedded")]
pub use pairing::{
    pairing_cancel, pairing_commit, pairing_poll, pairing_scan, pairing_start, PairingImported,
    PairingPreview, PairingScan,
};
#[cfg(all(feature = "embedded", target_os = "wasi"))]
pub use share::SignedGrant;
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

#[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
impl Node {
    pub(crate) fn from_inner(inner: lastdb_node::embedded::Node) -> Arc<Self> {
        Arc::new(Self { inner })
    }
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
    /// `relay_url`, when set and non-empty, configures this node's relay URL
    /// without mutating process environment variables. Non-empty URLs must use
    /// `https://` or loopback `http://`.
    ///
    /// # Errors
    ///
    /// The relay URL is invalid or the home could not be opened.
    #[uniffi::constructor]
    pub fn open(data_dir: String, relay_url: Option<String>) -> Result<Arc<Self>, FfiError> {
        let inner = lastdb_node::embedded::Node::open_with_relay(data_dir, relay_url)
            .map_err(FfiError::node)?;
        Ok(Arc::new(Self { inner }))
    }

    /// Flush and close every open database on this node. Safe to call more than once.
    ///
    /// # Errors
    ///
    /// A database did not flush cleanly before the close timeout.
    pub fn close(&self) -> Result<(), FfiError> {
        self.inner.close().map_err(FfiError::node)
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

    /// One sync turn that skips the databases the relay reports unchanged, and returns the ids of
    /// the databases whose turn ran: the ones whose records may have changed. A relay that does
    /// not serve `log.changed` runs and returns every database.
    ///
    /// # Errors
    ///
    /// The node is closed, or catch-up could not reopen the store.
    pub fn sync_changed(&self) -> Result<Vec<String>, FfiError> {
        self.inner.sync_changed().map_err(FfiError::node)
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
    /// `identity.key`. `relay_url` is scoped to this node just like [`open`].
    ///
    /// # Errors
    ///
    /// The seed is not 32 bytes, the relay URL is invalid, or the home could not be opened.
    #[uniffi::constructor]
    pub fn open_with_seed(
        data_dir: String,
        relay_url: Option<String>,
        seed: Vec<u8>,
    ) -> Result<Arc<Self>, FfiError> {
        let inner = lastdb_node::embedded::Node::open_with_seed(data_dir, relay_url, seed)
            .map_err(FfiError::node)?;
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

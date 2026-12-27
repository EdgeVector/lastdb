//! Direct-R2 DEV open and restore surfaces for the Swift / UniFFI SDK.
//!
//! The types are always exported so default XCFramework bindings stay stable once
//! landed. Bodies require the `direct-r2-dev` Cargo feature (and `embedded`).

use std::sync::Arc;

use crate::{FfiError, Node};

/// DEV direct-R2 configuration supplied by the host app.
#[derive(Debug, Clone, uniffi::Record)]
pub struct DirectR2DevConfig {
    /// Dedicated HTTPS read origin (`direct_r2_read_origin`), with no path, query, or credentials.
    pub read_origin: String,
}

#[cfg(not(all(feature = "embedded", feature = "direct-r2-dev")))]
fn unavailable() -> FfiError {
    FfiError::node("this build does not include direct-r2-dev")
}

#[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
fn open_inner(
    data_dir: String,
    relay_url: Option<String>,
    seed: Option<Vec<u8>>,
    read_origin: &str,
) -> Result<Arc<Node>, FfiError> {
    let inner = match seed {
        Some(seed) => {
            lastdb_node::embedded::open_direct_r2_with_seed(data_dir, relay_url, seed, read_origin)
        }
        None => lastdb_node::embedded::open_direct_r2(data_dir, relay_url, read_origin),
    }
    .map_err(FfiError::node)?;
    Ok(Node::from_inner(inner))
}

#[cfg(not(all(feature = "embedded", feature = "direct-r2-dev")))]
fn open_inner(
    _data_dir: String,
    _relay_url: Option<String>,
    _seed: Option<Vec<u8>>,
    _read_origin: &str,
) -> Result<Arc<Node>, FfiError> {
    Err(unavailable())
}

#[uniffi::export]
impl Node {
    /// Open a direct-R2 DEV home with an explicit read origin.
    ///
    /// Fresh enrolled homes are marked automatically; restored and marked homes reopen.
    ///
    /// # Errors
    ///
    /// This build lacks `direct-r2-dev`, the origin is invalid, or the home could not be opened.
    #[uniffi::constructor]
    #[allow(
        clippy::needless_pass_by_value,
        reason = "UniFFI lifts Swift DirectR2DevConfig as an owned Record"
    )]
    pub fn open_direct_r2(
        data_dir: String,
        relay_url: Option<String>,
        config: DirectR2DevConfig,
    ) -> Result<Arc<Self>, FfiError> {
        open_inner(data_dir, relay_url, None, &config.read_origin)
    }
}

/// Separate export so a build without `embedded` does not look up this constructor.
#[cfg(feature = "embedded")]
#[uniffi::export]
impl Node {
    /// [`Self::open_direct_r2`] with a host-held seed.
    ///
    /// # Errors
    ///
    /// The seed is not 32 bytes, this build lacks `direct-r2-dev`, or open failed.
    #[uniffi::constructor]
    #[allow(
        clippy::needless_pass_by_value,
        reason = "UniFFI lifts Swift DirectR2DevConfig as an owned Record"
    )]
    pub fn open_with_seed_direct_r2(
        data_dir: String,
        relay_url: Option<String>,
        seed: Vec<u8>,
        config: DirectR2DevConfig,
    ) -> Result<Arc<Self>, FfiError> {
        open_inner(data_dir, relay_url, Some(seed), &config.read_origin)
    }
}

/// Restore every owned DEV database into a fresh home through direct R2.
///
/// # Errors
///
/// This build lacks `direct-r2-dev`, the phrase/origin is invalid, or restore failed.
#[uniffi::export]
#[allow(
    clippy::needless_pass_by_value,
    reason = "UniFFI lifts Swift DirectR2DevConfig as an owned Record"
)]
pub fn restore_from_recovery_phrase_direct_r2(
    phrase: String,
    destination: &str,
    config: DirectR2DevConfig,
) -> Result<(), FfiError> {
    #[cfg(all(feature = "embedded", feature = "direct-r2-dev"))]
    {
        lastdb_node::embedded::restore_from_recovery_phrase_direct_r2(
            phrase,
            std::path::Path::new(destination),
            &config.read_origin,
        )
        .map_err(FfiError::node)
    }
    #[cfg(not(all(feature = "embedded", feature = "direct-r2-dev")))]
    {
        let _ = (phrase, destination, config);
        Err(unavailable())
    }
}

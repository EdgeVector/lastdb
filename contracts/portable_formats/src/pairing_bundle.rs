//! The pairing bundle: the identity one device seals for another.
//!
//! The bundle is JSON, sealed in one mailbox object to the one-time key of a pairing code. It
//! is its own wire type with its own database rows and its own version: it does not carry
//! either side's home files. The sending node writes the rows from its registry; the receiving
//! node writes its registry in its own home format from the rows.
//!
//! A reader ignores a member it does not know. A `version` above [`BUNDLE_VERSION`], or a read
//! key source it does not know, is [`TooNew`]: the receiving app must be updated.
//!
//! The bundle is bound to the code that asked for it: `session` is the mailbox address,
//! `recipient` the one-time public key and `expires_at_ms` the expiry of the code. A reader
//! refuses a bundle whose binding differs from its own code.

use serde::{Deserialize, Serialize};
use zeroize::Zeroize;

use crate::TooNew;

/// The bundle version this build writes and reads.
pub const BUNDLE_VERSION: u32 = 1;

/// The sealed identity. `seed` and the given read keys are cleared when the value leaves
/// memory. `Debug` is not derived.
#[derive(Serialize, Deserialize)]
pub struct PairingBundle {
    pub version: u32,
    /// The mailbox address of the code, 64 lower-case hex digits.
    pub session: String,
    /// The one-time X25519 public key of the code, 64 lower-case hex digits.
    pub recipient: String,
    /// The expiry of the code, in milliseconds since the epoch.
    pub expires_at_ms: u64,
    /// The name of the default database: what the receiving device shows.
    pub name: String,
    /// The first 16 hex digits of the node fingerprint.
    pub fingerprint: String,
    /// The LastDB Cloud account id of the node ([`crate::recovery::account_id`]).
    pub account: String,
    /// The node's public key, 64 lower-case hex digits.
    pub owner: String,
    /// The node seed, 64 lower-case hex digits.
    pub seed: String,
    /// The id of the default database.
    pub default_database: String,
    pub databases: Vec<PairingDatabase>,
}

impl Drop for PairingBundle {
    fn drop(&mut self) {
        self.seed.zeroize();
        for row in &mut self.databases {
            if let PairingReadKey::Given { key, link, .. } = &mut row.read_key {
                key.zeroize();
                link.zeroize();
            }
        }
    }
}

/// One database the identity holds.
#[derive(Clone, Serialize, Deserialize)]
pub struct PairingDatabase {
    /// The database id, 64 lower-case hex digits.
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub read_key: PairingReadKey,
    /// The relay of a received database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay: Option<String>,
}

/// Where the read key of a database comes from.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum PairingReadKey {
    /// The node seed derives it (a database this identity created).
    Derived,
    /// A share link gave it.
    Given {
        /// The read key, 64 lower-case hex digits.
        key: String,
        /// The owner of the database, 64 lower-case hex digits.
        owner: String,
        /// The share link ([`crate::share_link`]).
        link: String,
    },
    /// A source a newer LastDB wrote.
    #[serde(other)]
    Unknown,
}

/// A bundle that cannot be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BundleError {
    #[error("pairing bundle is not valid")]
    Invalid,
    #[error(transparent)]
    TooNew(TooNew),
}

impl PairingBundle {
    /// Read a bundle from its JSON bytes.
    ///
    /// # Errors
    ///
    /// [`BundleError::TooNew`] for a newer version or read key source,
    /// [`BundleError::Invalid`] otherwise.
    pub fn from_json(bytes: &[u8]) -> Result<Self, BundleError> {
        #[derive(Deserialize)]
        struct Version {
            version: u32,
        }
        let Version { version } =
            serde_json::from_slice(bytes).map_err(|_| BundleError::Invalid)?;
        if version > BUNDLE_VERSION {
            return Err(BundleError::TooNew(TooNew {
                what: "pairing bundle",
                version: u64::from(version),
            }));
        }
        if version != BUNDLE_VERSION {
            return Err(BundleError::Invalid);
        }
        let bundle: Self = serde_json::from_slice(bytes).map_err(|_| BundleError::Invalid)?;
        if bundle
            .databases
            .iter()
            .any(|row| matches!(row.read_key, PairingReadKey::Unknown))
        {
            return Err(BundleError::TooNew(TooNew {
                what: "pairing bundle",
                version: u64::from(version),
            }));
        }
        Ok(bundle)
    }
}

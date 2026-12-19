//! Snapshot manifest wire DTO: the native files of a frozen database, named by digest.
//!
//! Stored as an opaque blob on the relay and referenced by digest and length from a `snapshot`
//! signed-log entry. Store-layout path checks remain in the database consumer; structural checks
//! live here.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{is_hex64, MANIFEST_VERSION};

/// One native file listed by a [`SnapshotManifest`]. A reader skips a member it does not know.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SnapshotFileEntry {
    /// Relative path under the database data directory, e.g. `records/runs/<uuid>.run`.
    pub path: String,
    /// Length of the file in bytes (strictly positive; relays do not store empty blobs).
    pub bytes: u64,
    /// SHA-256 digest of the file bytes, 64 lowercase hex characters.
    pub blob_id: String,
}

/// The manifest blob of a snapshot. A reader skips a member it does not know.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SnapshotManifest {
    /// Format version, [`MANIFEST_VERSION`]. Required: a manifest without it is refused.
    pub version: u32,
    /// Unique identifier for this upload. Two manifests of equal files still differ by it.
    pub upload_id: String,
    /// Listed files, ascending by path.
    pub files: Vec<SnapshotFileEntry>,
}

impl SnapshotManifest {
    /// A manifest for a new upload. It names [`MANIFEST_VERSION`].
    #[must_use]
    pub const fn new(upload_id: String, files: Vec<SnapshotFileEntry>) -> Self {
        Self {
            version: MANIFEST_VERSION,
            upload_id,
            files,
        }
    }

    /// Read the bytes of a stored manifest. `version` is required; unknown members are skipped.
    ///
    /// # Errors
    ///
    /// A message when the bytes are not a manifest.
    pub fn read_stored(bytes: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(bytes).map_err(|_| "not a snapshot manifest".to_owned())
    }

    /// The bytes of a manifest a node uploads.
    ///
    /// # Errors
    ///
    /// A message when the manifest fails [`Self::validate_structure`].
    pub fn upload_bytes(&self) -> Result<Vec<u8>, String> {
        self.validate_structure()?;
        serde_json::to_vec(self).map_err(|_| "cannot encode the manifest".to_owned())
    }

    /// Total byte length across all listed files.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.files.iter().map(|file| file.bytes).sum()
    }

    /// Validate version, non-empty unique paths, digests, and non-zero lengths. Another version
    /// is a later manifest: the message says the snapshot needs a newer LastDB.
    ///
    /// Does not enforce store-specific directory rules (callers validate native path whitelists
    /// alongside this check).
    ///
    /// # Errors
    ///
    /// Returns a descriptive message when the manifest violates any structural invariant.
    pub fn validate_structure(&self) -> Result<(), String> {
        if !matches!(
            self.version,
            MANIFEST_VERSION | crate::ATTACHMENT_MANIFEST_VERSION
        ) {
            return Err(format!(
                "the snapshot manifest has version {}; this snapshot needs a newer LastDB",
                self.version
            ));
        }
        validate_entries_structure(&self.files)
    }
}

/// Validate structural invariants on a slice of [`SnapshotFileEntry`] values.
///
/// # Errors
///
/// Returns a descriptive message when any entry is invalid, empty, or duplicated. The file count
/// is not part of the format: a writer keeps to [`crate::MAX_MANIFEST_FILES`], and a reader bounds
/// the manifest by its byte length.
pub fn validate_entries_structure(files: &[SnapshotFileEntry]) -> Result<(), String> {
    let mut paths = BTreeSet::new();
    let mut total = 0u64;
    for entry in files {
        total = total
            .checked_add(entry.bytes)
            .ok_or("the total snapshot size overflows")?;
        if entry.path.is_empty() || !paths.insert(entry.path.as_str()) {
            return Err("a snapshot lists an unexpected or repeated file".into());
        }
        if !is_hex64(&entry.blob_id) {
            return Err("a snapshot lists a file with a bad digest".into());
        }
        if entry.bytes == 0 {
            return Err("a snapshot lists an empty file".into());
        }
    }
    Ok(())
}

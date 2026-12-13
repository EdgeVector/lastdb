//! Snapshot manifest wire DTO: the native files of a frozen database, named by digest.
//!
//! Stored as an opaque blob on the relay and referenced by digest and length from a `snapshot`
//! signed-log entry. Store-layout path checks remain in the database consumer; structural checks
//! live here.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{is_hex64, MANIFEST_VERSION, MAX_MANIFEST_FILES};

/// One native file listed by a [`SnapshotManifest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotFileEntry {
    /// Relative path under the database data directory, e.g. `disk-run/runs/<uuid>.ldrun`.
    pub path: String,
    /// Length of the file in bytes (strictly positive; relays do not store empty blobs).
    pub bytes: u64,
    /// SHA-256 digest of the file bytes, 64 lowercase hex characters.
    pub sha256: String,
}

/// The manifest blob of a snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SnapshotManifest {
    /// Format version, [`MANIFEST_VERSION`]. Every manifest written under this protocol names
    /// it. A manifest stored before that has none: [`Self::read_stored`] reads it.
    pub version: u32,
    /// Unique identifier for this upload. Two manifests of equal files still differ by it.
    pub upload_id: String,
    /// Listed files, ascending by path.
    pub files: Vec<SnapshotFileEntry>,
}

/// A manifest as stored. The one declared exception of this type: a manifest stored before
/// manifests named their version has no `version`, and reads as [`MANIFEST_VERSION`]. Its
/// stored bytes are kept, since a snapshot entry names the manifest by digest.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredManifest {
    #[serde(default = "legacy_version")]
    version: u32,
    upload_id: String,
    files: Vec<SnapshotFileEntry>,
}

const fn legacy_version() -> u32 {
    MANIFEST_VERSION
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

    /// Read the bytes of a stored manifest. A manifest without `version` is one stored before
    /// manifests named it, and is read as [`MANIFEST_VERSION`].
    ///
    /// # Errors
    ///
    /// A message when the bytes are not a manifest.
    pub fn read_stored(bytes: &[u8]) -> Result<Self, String> {
        let stored: StoredManifest =
            serde_json::from_slice(bytes).map_err(|_| "not a snapshot manifest".to_owned())?;
        Ok(Self {
            version: stored.version,
            upload_id: stored.upload_id,
            files: stored.files,
        })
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

    /// Validate version, file count, non-empty unique paths, digests, and non-zero lengths.
    ///
    /// Does not enforce store-specific directory rules (callers validate native path whitelists
    /// alongside this check).
    ///
    /// # Errors
    ///
    /// Returns a descriptive message when the manifest violates any structural invariant.
    pub fn validate_structure(&self) -> Result<(), String> {
        if self.version != MANIFEST_VERSION {
            return Err(format!(
                "unsupported snapshot manifest version {}",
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
/// Returns a descriptive message when any entry is invalid, empty, duplicated, or exceeds
/// [`MAX_MANIFEST_FILES`].
pub fn validate_entries_structure(files: &[SnapshotFileEntry]) -> Result<(), String> {
    if files.len() > MAX_MANIFEST_FILES {
        return Err("a snapshot lists too many files".into());
    }
    let mut paths = BTreeSet::new();
    for entry in files {
        if entry.path.is_empty() || !paths.insert(entry.path.as_str()) {
            return Err("a snapshot lists an unexpected or repeated file".into());
        }
        if !is_hex64(&entry.sha256) {
            return Err("a snapshot lists a file with a bad digest".into());
        }
        if entry.bytes == 0 {
            return Err("a snapshot lists an empty file".into());
        }
    }
    Ok(())
}

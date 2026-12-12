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
    /// Format version. Writers always name [`MANIFEST_VERSION`]; manifests stored by earlier
    /// nodes omit it and read as that version. Their bytes are kept as stored, since a snapshot
    /// entry names the manifest by digest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
    /// Unique identifier for this upload. Two manifests of equal files still differ by it.
    pub upload_id: String,
    /// Listed files, ascending by path.
    pub files: Vec<SnapshotFileEntry>,
}

impl SnapshotManifest {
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
        if let Some(version) = self.version.filter(|&v| v != MANIFEST_VERSION) {
            return Err(format!("unsupported snapshot manifest version {version}"));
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

//! One planned write of a shared database, as the signed log carries it.
//!
//! A write to a shared database this node owns is signed in its commit by the
//! store (`crate::database_author`), as a write to the personal database is. A
//! write to a received database under a write lease is signed after its commit
//! by `lease_member`, from these planned mutations.

use fold_db::schema::types::Mutation;

use super::owned_attachment::OwnedFile;

/// One FoldDB mutation to carry as a signed direct `data` entry.
pub struct OwnedMutation {
    pub mutation: Mutation,
    pub record_key: String,
    pub file: OwnedFile,
}

impl OwnedMutation {
    pub(super) fn plain(&self) -> Result<Vec<u8>, String> {
        let (marker, cleared) = match &self.file {
            OwnedFile::Put { marker, .. } => (Some(marker), false),
            OwnedFile::Clear => (None, true),
            OwnedFile::Keep => (None, false),
        };
        fold_db::storage::disk_backup::accepted::record_plain(&self.mutation, marker, None, cleared)
            .map_err(|error| error.to_string())
    }
}

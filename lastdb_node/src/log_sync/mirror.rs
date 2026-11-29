//! One planned write of a shared database, as the signed log carries it.
//!
//! A write to a shared database this node owns is signed in its commit by the
//! store (`crate::database_author`), as a write to the personal database is.

use fold_db::schema::types::Mutation;

use super::owned_attachment::OwnedFile;

/// One FoldDB mutation to carry as a signed direct `data` entry.
pub struct OwnedMutation {
    pub mutation: Mutation,
    pub record_key: String,
    pub file: OwnedFile,
}

//! Which database of this node a selector names.
//!
//! One function for every call that names a database, by id or by name. The node keeps
//! two lists of names until the layout on disk is one (`docs/designs/one-database-type.md`,
//! step 8); both are read here, and the answer is an id of the one table of open
//! databases. Nothing a caller does with the id depends on which list held the name.

use super::Host;
use crate::registered_share;
use crate::share_cache::ShareCacheError;

/// Why a selector names no database of this node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoDatabase {
    /// The selector is not an id or a name.
    Invalid,
    /// No database of this node has that id or name.
    NotRegistered,
    /// A list of names could not be read.
    RegistryUnavailable,
}

impl NoDatabase {
    /// The status and the text a request gets.
    pub(crate) fn status(self) -> (u16, &'static str) {
        match self {
            Self::Invalid => (400, "invalid database identifier"),
            Self::NotRegistered => (404, "database is not registered on this node"),
            Self::RegistryUnavailable => (503, "database registry is unavailable"),
        }
    }
}

impl Host {
    /// The id of the database `selector` names, by id or by name.
    pub(crate) fn database_id(&self, selector: &str) -> Result<String, NoDatabase> {
        if !crate::profile::valid_label_64(selector) {
            return Err(NoDatabase::Invalid);
        }
        if let Some(id) = self.owned.id_of(selector) {
            return Ok(id);
        }
        match registered_share::resolve(&self.home, selector) {
            Ok(Some(share)) if share.signed_log => Ok(share.id.as_str().to_owned()),
            Ok(_) => Err(NoDatabase::NotRegistered),
            Err(ShareCacheError::Invalid("database name")) => Err(NoDatabase::Invalid),
            Err(_) => Err(NoDatabase::RegistryUnavailable),
        }
    }
}

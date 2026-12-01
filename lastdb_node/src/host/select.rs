//! Which database of this node a selector names.
//!
//! One function for every call that names a database, by id or by name. Every database of
//! this node lives in the one registry (`self.owned`), and the answer is an id of the one
//! table of open databases.

use super::Host;

/// Why a selector names no database of this node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoDatabase {
    /// The selector is not an id or a name.
    Invalid,
    /// No database of this node has that id or name.
    NotRegistered,
}

impl NoDatabase {
    /// The status and the text a request gets.
    pub(crate) fn status(self) -> (u16, &'static str) {
        match self {
            Self::Invalid => (400, "invalid database identifier"),
            Self::NotRegistered => (404, "database is not registered on this node"),
        }
    }
}

impl Host {
    /// The id of the database `selector` names, by id or by name.
    pub(crate) fn database_id(&self, selector: &str) -> Result<String, NoDatabase> {
        if !crate::profile::valid_label_64(selector) {
            return Err(NoDatabase::Invalid);
        }
        self.owned.id_of(selector).ok_or(NoDatabase::NotRegistered)
    }
}

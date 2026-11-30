//! What this node may do in a database, derived from the database's birth and its grants.
//!
//! The node does not keep a kind for a database. Each time it needs to know, it derives:
//!
//! - what it may do: each question "may this node do this operation" is asked of
//!   `mutation_log::admit`, the one admission function the relays also call. The birth is
//!   read there as the grant of the key that signed it. No line of the node compares its
//!   key with the owner's key to choose a path: the owner's node and a member's node run the
//!   same lines and get different answers.
//! - `role`: what the grant book gives this node's key now (`GrantBook::role_of`; the owner
//!   holds `write`).
//!
//! Nothing here states a rule of its own.

use fold_db::fold_db_core::FoldDB;
use mutation_log::{admit, GrantBook, GrantState, NodeKey, Operation, Role};

use super::{cited, SyncDatabase};
use crate::log_sync::chain_grant::now_ms;

impl SyncDatabase {
    /// The node key that signed the birth of this database.
    pub(in crate::log_sync) fn owner_key(&self) -> NodeKey {
        self.birth_entry.header().node_key
    }

    /// Whether this node may do `operation` in this database, asked with no grant read. It
    /// is for the operations no grant gives (`admit` answers them from the birth alone): a
    /// log segment, the list of every stream, a trim, a drop of stored files. A question a
    /// grant can answer goes to [`Self::admits`] with the grant book.
    pub(in crate::log_sync) fn may(&self, operation: Operation<'_>) -> bool {
        let owner = self.owner_key();
        let node = self.identity.node_key;
        admit(&node, Some(&owner), &GrantState::empty(), 0, operation).is_ok()
    }

    /// Whether this node may do `operation` in this database now, by the birth and the grants
    /// of `book`, the grant book of its store.
    pub(in crate::log_sync) fn admits(&self, book: &GrantBook, operation: Operation<'_>) -> bool {
        let owner = self.owner_key();
        let node = self.identity.node_key;
        admit(&node, Some(&owner), book.state(), now_ms(), operation).is_ok()
    }
}

/// `role`: what the birth and the grants in `store` give `node` now. The owner holds `write`.
/// `None` when the store holds no birth yet, or the grants give `node` nothing.
pub(in crate::log_sync) async fn role_in(
    store: &FoldDB,
    node: &NodeKey,
) -> Result<Option<Role>, String> {
    let owner = cited::birth(store)
        .await?
        .map(|birth| birth.header().node_key);
    let book = cited::grant_book(store).await?;
    Ok(book.role_of(owner, node, now_ms()))
}

/// What a record write by this node becomes in a database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WritePath {
    /// The node writes the record and signs the entry.
    Direct,
    /// The node signs a proposal, and a node that may decide it publishes it or does not.
    Propose,
    /// The node holds no permission to write.
    Neither,
}

/// What `admit` lets this node do with a record write in the database `database_id`, whose
/// open store is `store`: the first that it allows of a direct write and a proposal. Every
/// node runs these lines for every database; the answer differs by what its key holds.
/// A store with no author keeps no signed log, so nothing is asked: the write is direct.
pub(crate) async fn write_path(
    host: &crate::host::Host,
    database_id: &str,
    store: &FoldDB,
) -> Result<WritePath, String> {
    let Some(author) = crate::database_author::of(&host.home, database_id) else {
        return Ok(WritePath::Direct);
    };
    if author.writes_directly() {
        return Ok(WritePath::Direct);
    }
    let book = cited::grant_book(store).await?;
    if author.admits(book.state(), now_ms(), Operation::Propose) {
        return Ok(WritePath::Propose);
    }
    Ok(WritePath::Neither)
}

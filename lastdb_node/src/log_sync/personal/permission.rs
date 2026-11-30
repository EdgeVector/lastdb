//! What this node may do in a database, derived from the database's birth and its grants.
//!
//! The node does not keep a kind for a database. Each time it needs to know, it derives:
//!
//! - `owner`: this node's key is the key that signed the birth. The owner's devices sign the
//!   entries that count, decide the proposals and keep the inbox, publish the snapshot and
//!   sweep the relay.
//! - `role`: what the grant book gives this node's key now (`GrantBook::role_of`; the owner
//!   holds `write`).
//!
//! A question of the form "may this node do this operation" is asked of `mutation_log::admit`,
//! the one admission function the relays also call. Nothing here states a rule of its own.

use fold_db::fold_db_core::FoldDB;
use mutation_log::{admit, GrantBook, NodeKey, Operation, Role};
use zeroize::Zeroizing;

use super::{cited, Ctx, SyncDatabase};
use crate::log_sync::chain_grant::now_ms;

impl SyncDatabase {
    /// The node key that signed the birth of this database.
    pub(in crate::log_sync) fn owner_key(&self) -> NodeKey {
        self.birth_entry.header().node_key
    }

    /// `owner`: this node's key is the birth's owner key.
    pub(in crate::log_sync) fn owner(&self) -> bool {
        self.identity.node_key == self.owner_key()
    }

    /// Whether this node may do `operation` in this database now, by the birth and the grants
    /// of `book`, the grant book of its store.
    pub(in crate::log_sync) fn admits(&self, book: &GrantBook, operation: Operation<'_>) -> bool {
        let owner = self.owner_key();
        let node = self.identity.node_key;
        admit(&node, Some(&owner), book.state(), now_ms(), operation).is_ok()
    }
}

impl Ctx<'_> {
    /// True for the database an app reaches when it names none. The node's status shows the
    /// snapshot and the sweep of this one database. It is an id, not a kind.
    pub(super) fn is_default(&self) -> bool {
        let seed = Zeroizing::new(self.host.keypair.secret_key_bytes());
        crate::personal_identity::database_id(&seed) == self.database_id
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

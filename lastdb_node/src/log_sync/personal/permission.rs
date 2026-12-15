//! What this node may do in a database, derived from the database's creation and its grants.
//!
//! The node does not keep a kind for a database. Each time it needs to know, it derives:
//!
//! - what it may do: each question "may this node do this operation" is asked of
//!   `mutation_log::admit`, the one admission function the relays also call. The creation is
//!   read there as the grant of the key that signed it. No line of the node compares its
//!   key with the owner's key to choose a path: the owner's node and a member's node run the
//!   same lines and get different answers.
//! - `role`: what the grant book gives this node's key now (`GrantBook::role_of`; the owner
//!   holds `write`).
//!
//! Nothing here states a rule of its own.

use fold_db::fold_db_core::FoldDB;
use mutation_log::{admit, GrantBook, GrantState, NodeKey, Operation, Role};

use crate::database_author::MemberWrite;

use super::{cited, SyncDatabase};
use crate::log_sync::chain_grant::now_ms;

impl SyncDatabase {
    /// The node key that signed the creation of this database.
    pub(in crate::log_sync) fn owner_key(&self) -> NodeKey {
        self.creation_entry.header().signer
    }

    /// Whether this node may do `operation` in this database, asked with no grant read. It
    /// is for the operations no grant gives (`admit` answers them from the creation alone): a
    /// log segment, a trim, a drop of stored files. A question a grant can answer goes to
    /// [`Self::admits`] with the grant book. ListStreams for readers needs the grant book.
    pub(in crate::log_sync) fn may(&self, operation: Operation<'_>) -> bool {
        let owner = self.owner_key();
        let node = self.identity.signer;
        admit(&node, Some(&owner), &GrantState::empty(), 0, operation).is_ok()
    }

    /// Whether this node may do `operation` in this database now, by the creation and the grants
    /// of `book`, the grant book of its store.
    pub(in crate::log_sync) fn admits(&self, book: &GrantBook, operation: Operation<'_>) -> bool {
        let owner = self.owner_key();
        let node = self.identity.signer;
        admit(&node, Some(&owner), book.state(), now_ms(), operation).is_ok()
    }
}

/// `role`: what the creation and the grants in `store` give `node` now. The owner holds `write`.
/// `None` when the store holds no creation yet, or the grants give `node` nothing.
pub(in crate::log_sync) async fn role_in(
    store: &FoldDB,
    node: &NodeKey,
) -> Result<Option<Role>, String> {
    let owner = cited::creation(store)
        .await?
        .map(|creation| creation.header().signer);
    let book = cited::grant_book(store).await?;
    Ok(book.role_of(owner, node, now_ms()))
}

/// What a record write by this node becomes in a database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WritePath {
    /// The node writes the record and signs the entry.
    Direct,
    /// Commit a record as a member and cite the write grant.
    MemberDirect(MemberWrite),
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
    let now = now_ms();
    if author.admits(book.state(), now, Operation::WriteDirect) {
        let local_floor = store
            .mutation_manager()
            .local_signing_order_floor()
            .await
            .unwrap_or(0);
        let creation_floor = author
            .creation()
            .map_or(0, |(_, order)| order.saturating_add(1));
        let min_order = now.max(local_floor).max(creation_floor);
        let max_order =
            now.saturating_add(crate::database_author::MAX_MEMBER_CLIENT_FUTURE_SKEW_MS);
        if let Some(grant) = book
            .write_grant_for_bounded(author.identity().signer, now, min_order, max_order)
            .filter(|grant| min_order.max(grant.position.time.saturating_add(1)) <= max_order)
            .and_then(MemberWrite::from_grant)
        {
            return Ok(WritePath::MemberDirect(grant));
        }
    }
    if author.admits(book.state(), now, Operation::Propose) {
        return Ok(WritePath::Propose);
    }
    Ok(WritePath::Neither)
}

pub(crate) use lastdb_api::DatabasesMay as Held;

/// What a node holds in a store that keeps no signed log: nothing is asked of `admit`,
/// and nothing leaves the store.
const LOCAL_HELD: Held = Held {
    read: true,
    write: true,
    propose: false,
    attach_files: false,
    grant: false,
    snapshot: false,
    cleanup: false,
};

/// What `admit` lets this node do in the database `database_id`, whose open store is
/// `store`, and the role its grants give it there. Every node runs these lines for every
/// database.
pub(crate) async fn held(
    host: &crate::host::Host,
    database_id: &str,
    store: &FoldDB,
) -> Result<(Held, Option<Role>), String> {
    let Some(author) = crate::database_author::of(&host.home, database_id) else {
        return Ok((LOCAL_HELD, None));
    };
    let book = cited::grant_book(store).await?;
    let now = now_ms();
    let may = |operation| author.admits(book.state(), now, operation);
    let own_stream = may(Operation::DepositSegment);
    let held = Held {
        read: may(Operation::Read),
        write: may(Operation::WriteDirect),
        propose: may(Operation::Propose),
        attach_files: may(Operation::BlobPut),
        grant: own_stream,
        snapshot: own_stream,
        cleanup: may(Operation::Trim),
    };
    let node = author.identity().signer;
    Ok((held, role_in(store, &node).await?))
}

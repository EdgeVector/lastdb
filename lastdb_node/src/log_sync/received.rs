//! The role of a node in a received database, folded from its signed grants.

use mutation_log::{NodeKey, Role, VerifiedHistory};

/// Folded role for `node` in `history`: owner is Write; else the grant window;
/// else a public `any` role when present.
pub(crate) fn role_of(history: &VerifiedHistory, node: NodeKey) -> Option<Role> {
    if history.owner() == Some(node) {
        return Some(Role::Write);
    }
    history.grants().reader_role(&node)
}

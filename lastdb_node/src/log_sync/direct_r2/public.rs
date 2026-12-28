//! The turns of received databases on a node whose supervisor does not run.
//!
//! That is a home on the relay log, and a Direct Sync home without an account. The node key
//! signs for a member, and what it may do comes from the owner's grants alone: it reads with a
//! read grant (its own or the public one), and it sends its writes or proposals with a grant
//! that takes them.

mod turn;

pub(in crate::log_sync) use turn::step;
pub(super) use turn::{catch_up_until_read, may_read};

use crate::host::Host;

/// True when [`step`] runs the turns of this database in place of the relay turn.
///
/// The supervisor of a Direct Sync home with an account runs them itself.
#[must_use]
pub(in crate::log_sync) fn drives(host: &Host, database_id: &str) -> bool {
    !host.direct_r2 && super::share::is_given_direct_r2(host, database_id)
}

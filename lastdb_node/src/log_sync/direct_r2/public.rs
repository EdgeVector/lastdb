//! The turns of received databases on a node whose supervisor does not run.
//!
//! That is a home without an account. The node key
//! signs for a member, and what it may do comes from the owner's grants alone: it reads with a
//! read grant (its own or the public one), and it sends its writes or proposals with a grant
//! that takes them.

mod turn;

pub(in crate::log_sync) use turn::step;
pub(super) use turn::{catch_up_until_read, may_read};

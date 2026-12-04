//! Active grant selection for member proposals and direct writes.

use super::{may_propose, BookGrant, GrantBook, OrderKey};
use crate::ids::{EntryHash, NodeKey};
use crate::kinds::{Grantee, Role};

impl GrantBook {
    /// Hash, lamport, and `until_ms` of a grant to `grantee` that permits
    /// proposing (`submit`) and is in force at `at_ms` (`until_ms > at_ms`),
    /// preferring immediately usable grants (`lamport <= at_ms`) with the
    /// furthest expiry.
    #[must_use]
    pub fn propose_grant_for(&self, grantee: Grantee, at_ms: u64) -> Option<(EntryHash, u64, u64)> {
        self.propose_grant_for_bounded(grantee, at_ms, u64::MAX)
    }

    /// Like [`Self::propose_grant_for`], preferring grants usable at `at_ms`
    /// (`lamport <= at_ms`) and then grants whose next order stays within
    /// `max_order_ms`, so a future-stamped renewal cannot shadow a still-valid grant.
    #[must_use]
    pub fn propose_grant_for_bounded(
        &self,
        grantee: Grantee,
        at_ms: u64,
        max_order_ms: u64,
    ) -> Option<(EntryHash, u64, u64)> {
        self.grants
            .values()
            .filter(|grant| {
                grant.body.grantee == grantee
                    && may_propose(Some(grant.body.role))
                    && grant.body.until_ms > at_ms
            })
            .max_by_key(|grant| grant_rank(grant, at_ms, max_order_ms))
            .map(|grant| {
                (
                    grant.entry_hash,
                    grant.position.lamport,
                    grant.body.until_ms,
                )
            })
    }

    /// A member's direct-write grant in force, preferring immediately usable grants
    /// (`lamport <= now`) with the furthest expiry.
    #[must_use]
    pub fn write_grant_for(&self, node: NodeKey, now: u64) -> Option<&BookGrant> {
        self.write_grant_for_bounded(node, now, u64::MAX)
    }

    /// Like [`Self::write_grant_for`], preferring grants usable at `now` and then
    /// grants whose next order stays within `max_order_ms`.
    #[must_use]
    pub fn write_grant_for_bounded(
        &self,
        node: NodeKey,
        now: u64,
        max_order_ms: u64,
    ) -> Option<&BookGrant> {
        self.grants()
            .filter(|grant| {
                grant.body.grantee == Grantee::Member(node)
                    && grant.body.role == Role::Write
                    && grant.body.until_ms > now
            })
            .max_by_key(|grant| grant_rank(grant, now, max_order_ms))
    }
}

/// Rank an active grant for signing at `at_ms` under a `max_order_ms` ceiling:
/// valid order window first, then `lamport <= at_ms` (tier 2), then `lamport + 1 <= max_order_ms`
/// (tier 1), then furthest `until_ms`, breaking ties by owner order.
fn grant_rank(grant: &BookGrant, at_ms: u64, max_order_ms: u64) -> (bool, u8, u64, OrderKey) {
    let next_order = grant.position.lamport.saturating_add(1);
    let has_window = grant.body.until_ms > next_order && next_order < crate::LAMPORT_LIMIT;
    let tier = if grant.position.lamport <= at_ms && next_order <= max_order_ms {
        2
    } else if next_order <= max_order_ms {
        1
    } else {
        0
    };
    (has_window, tier, grant.body.until_ms, grant.order())
}

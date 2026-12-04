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
        self.propose_grant_for_bounded(grantee, at_ms, at_ms, u64::MAX)
    }

    /// Like [`Self::propose_grant_for`], ranking grants against the effective
    /// signing floor `min_order_ms` and relay skew ceiling `max_order_ms` so an
    /// older grant expiring before `min_order_ms` cannot shadow a valid renewal
    /// and a too-far-future renewal cannot shadow an immediately usable grant.
    #[must_use]
    pub fn propose_grant_for_bounded(
        &self,
        grantee: Grantee,
        at_ms: u64,
        min_order_ms: u64,
        max_order_ms: u64,
    ) -> Option<(EntryHash, u64, u64)> {
        let floor = min_order_ms.max(at_ms);
        self.grants
            .values()
            .filter(|grant| {
                grant.body.grantee == grantee
                    && may_propose(Some(grant.body.role))
                    && grant.body.until_ms > at_ms
            })
            .max_by_key(|grant| grant_rank(grant, floor, max_order_ms))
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
        self.write_grant_for_bounded(node, now, now, u64::MAX)
    }

    /// Like [`Self::write_grant_for`], ranking grants against the effective
    /// signing floor `min_order_ms` and relay skew ceiling `max_order_ms`.
    #[must_use]
    pub fn write_grant_for_bounded(
        &self,
        node: NodeKey,
        now: u64,
        min_order_ms: u64,
        max_order_ms: u64,
    ) -> Option<&BookGrant> {
        let floor = min_order_ms.max(now);
        self.grants()
            .filter(|grant| {
                grant.body.grantee == Grantee::Member(node)
                    && grant.body.role == Role::Write
                    && grant.body.until_ms > now
            })
            .max_by_key(|grant| grant_rank(grant, floor, max_order_ms))
    }
}

/// Rank an active grant for signing at or above `min_order_ms` under a
/// `max_order_ms` ceiling:
/// - tier 3: accommodates `min_order_ms` within `max_order_ms` without bumping
///   the clock past `min_order_ms` (`lamport <= min_order_ms`);
/// - tier 2: accommodates `effective_order` within `max_order_ms` (future-stamped
///   renewal within skew allowance);
/// - tier 1: valid order window above `max_order_ms`;
/// - tier 0: expires at or before `effective_order` (cannot sign at `min_order_ms`).
///
/// Ties within a tier prefer the furthest `until_ms`, then owner order.
fn grant_rank(grant: &BookGrant, min_order_ms: u64, max_order_ms: u64) -> (u8, u64, OrderKey) {
    let effective_order = min_order_ms.max(grant.position.lamport.saturating_add(1));
    let fits_window =
        effective_order < grant.body.until_ms && effective_order < crate::LAMPORT_LIMIT;
    let fits_ceiling = effective_order <= max_order_ms;
    let tier = if fits_window && fits_ceiling && grant.position.lamport <= min_order_ms {
        3
    } else if fits_window && fits_ceiling {
        2
    } else if fits_window {
        1
    } else {
        0
    };
    (tier, grant.body.until_ms, grant.order())
}

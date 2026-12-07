//! Active grant selection for member proposals and direct writes.

use super::{may_propose, BookGrant, GrantBook, OrderKey};
use crate::ids::{EntryHash, NodeKey};
use crate::kinds::{Grantee, Role};

impl GrantBook {
    /// Hash, lamport, and `until_ms` of a grant to `grantee` that permits
    /// proposing (`submit`) and is in force at `at_ms` (`until_ms > at_ms`),
    /// preferring immediately usable grants (`lamport < at_ms`) with the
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
            .filter_map(|grant| {
                if grant.body.grantee != grantee
                    || !may_propose(Some(grant.body.role))
                    || grant.body.until_ms <= at_ms
                {
                    return None;
                }
                let rank = grant_rank(grant, floor, max_order_ms)?;
                Some((rank, grant))
            })
            .max_by_key(|(rank, _)| *rank)
            .map(|(_, grant)| {
                (
                    grant.entry_hash,
                    grant.position.lamport,
                    grant.body.until_ms,
                )
            })
    }

    /// A member's direct-write grant in force, preferring immediately usable grants
    /// (`lamport < now`) with the furthest expiry.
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
            .filter_map(|grant| {
                if grant.body.grantee != Grantee::Member(node)
                    || grant.body.role != Role::Write
                    || grant.body.until_ms <= now
                {
                    return None;
                }
                let rank = grant_rank(grant, floor, max_order_ms)?;
                Some((rank, grant))
            })
            .max_by_key(|(rank, _)| *rank)
            .map(|(_, grant)| grant)
    }
}

const NEAR_EXPIRY_HEADROOM_MS: u64 = 30_000;

/// Rank an active grant for signing at or above `min_order_ms` under a
/// `max_order_ms` ceiling. Returns `None` when the grant is already closed at
/// `effective_order` (`effective_order >= until_ms` or `>= LAMPORT_LIMIT`):
/// - tier 6: fits `effective_ceiling`, covers `effective_ceiling`
///   (`until_ms > min(max_order_ms, LAMPORT_LIMIT - 1)`), and needs no clock
///   bump (`lamport < min_order_ms`);
/// - tier 5: fits `effective_ceiling` and covers `effective_ceiling` (with a
///   small future bump within skew allowance);
/// - tier 4: fits `effective_ceiling`, has `>= 30s` headroom above
///   `effective_order`, and needs no clock bump;
/// - tier 3: fits `effective_ceiling` and has `>= 30s` headroom above
///   `effective_order` (preferring a valid slightly-ahead renewal over a `< 30s`
///   near-expiry grant);
/// - tier 2: fits `effective_ceiling` without bumping (`< 30s` remaining);
/// - tier 1: fits `effective_ceiling` with a future-stamped renewal (`< 30s` remaining);
/// - tier 0: valid order window above `effective_ceiling`.
///
/// Ties within a tier prefer the furthest `until_ms`, then owner order.
fn grant_rank(
    grant: &BookGrant,
    min_order_ms: u64,
    max_order_ms: u64,
) -> Option<(u8, u64, OrderKey)> {
    let effective_order = min_order_ms.max(grant.position.lamport.saturating_add(1));
    let fits_window =
        effective_order < grant.body.until_ms && effective_order < crate::LAMPORT_LIMIT;
    if !fits_window {
        return None;
    }
    let effective_ceiling = max_order_ms.min(crate::LAMPORT_LIMIT - 1);
    let fits_ceiling = effective_order <= effective_ceiling;
    let no_bump = grant.position.lamport < min_order_ms;
    let covers_ceiling = grant.body.until_ms > effective_ceiling;
    let ample_headroom =
        grant.body.until_ms.saturating_sub(effective_order) >= NEAR_EXPIRY_HEADROOM_MS;
    let tier = if fits_ceiling && covers_ceiling && no_bump {
        6
    } else if fits_ceiling && covers_ceiling {
        5
    } else if fits_ceiling && ample_headroom && no_bump {
        4
    } else if fits_ceiling && ample_headroom {
        3
    } else if fits_ceiling && no_bump {
        2
    } else if fits_ceiling {
        1
    } else {
        0
    };
    Some((tier, grant.body.until_ms, grant.order()))
}

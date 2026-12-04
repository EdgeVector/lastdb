//! The grant book and the counting rules of a shared database.
//!
//! The book holds the owner's grant entries of one database in owner order
//! (`lamport`, node key, device) and their folded [`GrantState`]. It is filled
//! one grant at a time with [`GrantBook::note`], from the signed-log rows a store
//! keeps. Grants only add; the order in which they are noted does not change any
//! answer.
//!
//! The counting rules are plain functions over that state:
//!
//! - The owner's direct entries count, and so do a write-grant member's direct
//!   entries on its own stream ([`crate::evaluate`]).
//! - A submit member signs proposals. A proposal enters the member's stream when
//!   a grant it cites lets it propose at the proposal's own order value
//!   ([`may_propose`]). It changes nothing until the owner incorporates it, and
//!   the owner incorporates it only when the proposer's role at that order value
//!   allows the change ([`proposal_may_write`]).
//! - Every grant has a grant end (`until_ms`). Owner devices renew a grant while
//!   its renew-until is ahead ([`GrantBook::due_renewals`], [`NewestGrant::renewal`]).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::entry::{EntryHeader, GrantBody};
use crate::grants::GrantState;
use crate::ids::{DeviceId, EntryHash, NodeKey};
use crate::kinds::{Grantee, Role};
use crate::payload::RecordPosition;

/// Owner order of a grant entry: `(lamport, node_key, device_id)`.
type OrderKey = (u64, NodeKey, DeviceId);

/// A grant period shorter than this is not renewed.
pub const MIN_RENEWAL_PERIOD_MS: u64 = 1_000;

/// One owner grant entry, as the book holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BookGrant {
    /// Hash of the grant entry.
    pub entry_hash: EntryHash,
    /// Position of the grant entry.
    pub position: RecordPosition,
    /// `writer_seq` of the entry on its owner device stream, when the holder kept it.
    pub writer_seq: Option<u64>,
    /// The entry's signed `authored_at_ms`, when the holder kept it.
    pub authored_at_ms: Option<u64>,
    /// The grant itself.
    pub body: GrantBody,
}

impl BookGrant {
    /// The book grant of a verified owner grant entry.
    #[must_use]
    pub fn of(
        entry_hash: EntryHash,
        position: RecordPosition,
        header: &EntryHeader,
        body: GrantBody,
    ) -> Self {
        Self {
            entry_hash,
            position,
            writer_seq: Some(header.writer_seq),
            authored_at_ms: Some(header.authored_at_ms),
            body,
        }
    }

    fn order(&self) -> OrderKey {
        (
            self.position.lamport,
            self.position.node_key,
            self.position.device_id,
        )
    }
}

/// The latest accepted publisher grant entry (the grant chain tip).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrantTip {
    /// Hash of the grant entry.
    pub entry_hash: EntryHash,
    /// `writer_seq` of the grant entry on its publisher device stream.
    pub writer_seq: u64,
    /// Order value (`lamport`) of the grant entry.
    pub lamport: u64,
}

/// The newest accepted publisher grant of one grantee, in owner order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewestGrant {
    /// Hash of the grant entry.
    pub entry_hash: EntryHash,
    /// Order value (`lamport`) of the grant entry.
    pub lamport: u64,
    /// The grant entry's signed `authored_at_ms`.
    pub authored_at_ms: u64,
    /// The grant itself.
    pub body: GrantBody,
}

impl NewestGrant {
    /// The grant period: from when the grant was signed to its grant end.
    #[must_use]
    pub fn period_ms(&self) -> u64 {
        self.body.until_ms.saturating_sub(self.authored_at_ms)
    }

    /// Whether an owner device renews this grant at `now`: renew-until is ahead,
    /// the grant ends before it, the period is long enough, and the grant ends
    /// within half a period.
    #[must_use]
    pub fn due_at(&self, now: u64) -> bool {
        let Some(renew_until) = self.body.renew_until_ms else {
            return false;
        };
        let period = self.period_ms();
        renew_until > now
            && self.body.until_ms < renew_until
            && period >= MIN_RENEWAL_PERIOD_MS
            && self.body.until_ms.saturating_sub(now) <= period / 2
    }

    /// The renewal of this grant, signed at `authored_at_ms`: the same grantee,
    /// role and renew-until, and a grant end one period later, never past
    /// renew-until.
    #[must_use]
    pub fn renewal(&self, authored_at_ms: u64) -> GrantBody {
        let renew_until = self.body.renew_until_ms.unwrap_or(self.body.until_ms);
        GrantBody {
            until_ms: authored_at_ms
                .saturating_add(self.period_ms())
                .min(renew_until),
            ..self.body.clone()
        }
    }

    /// Removing the grantee, signed at `authored_at_ms`: this grant with
    /// renew-until now. Renewal stops; the grant counts until its end.
    #[must_use]
    pub fn removal(&self, authored_at_ms: u64) -> GrantBody {
        GrantBody {
            renew_until_ms: Some(authored_at_ms),
            ..self.body.clone()
        }
    }
}

/// The owner's grants of one database, in owner order, with their fold.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GrantBook {
    /// Every noted grant, by owner order then hash.
    grants: BTreeMap<(OrderKey, EntryHash), BookGrant>,
    /// The union of every noted grant.
    state: GrantState,
}

impl GrantBook {
    /// An empty book.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A book of these grants.
    #[must_use]
    pub fn from_grants(grants: impl IntoIterator<Item = BookGrant>) -> Self {
        let mut book = Self::new();
        for grant in grants {
            book.note(grant);
        }
        book
    }

    /// Note one verified owner grant. Noting the same entry again changes
    /// nothing; returns whether the grant was new.
    pub fn note(&mut self, grant: BookGrant) -> bool {
        let key = (grant.order(), grant.entry_hash);
        if self.grants.contains_key(&key) {
            return false;
        }
        self.state.apply_grant(&grant.body);
        self.grants.insert(key, grant);
        true
    }

    /// The folded grants: the role of each grantee at a time.
    #[must_use]
    pub fn state(&self) -> &GrantState {
        &self.state
    }

    /// Every noted grant in owner order.
    pub fn grants(&self) -> impl Iterator<Item = &BookGrant> + '_ {
        self.grants.values()
    }

    /// The latest grant in owner order, among those whose `writer_seq` is held.
    #[must_use]
    pub fn latest(&self) -> Option<GrantTip> {
        self.grants.values().rev().find_map(|grant| {
            Some(GrantTip {
                entry_hash: grant.entry_hash,
                writer_seq: grant.writer_seq?,
                lamport: grant.position.lamport,
            })
        })
    }

    /// Hash and lamport of the latest grant to `grantee` in owner order.
    #[must_use]
    pub fn latest_for(&self, grantee: Grantee) -> Option<(EntryHash, u64)> {
        self.grants
            .values()
            .rev()
            .find(|grant| grant.body.grantee == grantee)
            .map(|grant| (grant.entry_hash, grant.position.lamport))
    }

    /// Hash, lamport, and `until_ms` of a grant to `grantee` that permits
    /// proposing (`submit`) and is in force at `at_ms` (`until_ms > at_ms`),
    /// choosing the furthest expiry (breaking ties by latest owner order).
    #[must_use]
    pub fn propose_grant_for(&self, grantee: Grantee, at_ms: u64) -> Option<(EntryHash, u64, u64)> {
        self.grants
            .values()
            .filter(|grant| {
                grant.body.grantee == grantee
                    && may_propose(Some(grant.body.role))
                    && grant.body.until_ms > at_ms
            })
            .max_by_key(|grant| (grant.body.until_ms, grant.order()))
            .map(|grant| {
                (
                    grant.entry_hash,
                    grant.position.lamport,
                    grant.body.until_ms,
                )
            })
    }

    /// A member's direct-write grant in force, preferring the furthest expiry.
    pub fn write_grant_for(&self, node: NodeKey, now: u64) -> Option<&BookGrant> {
        self.grants()
            .filter(|grant| {
                grant.body.grantee == Grantee::Member(node)
                    && grant.body.role == Role::Write
                    && grant.body.until_ms > now
            })
            .max_by_key(|grant| (grant.body.until_ms, grant.order()))
    }

    /// The newest grant of each grantee in owner order, among those whose
    /// `authored_at_ms` is held. Ascending by owner order.
    #[must_use]
    pub fn newest(&self) -> Vec<NewestGrant> {
        let mut newest: HashMap<Grantee, (OrderKey, NewestGrant)> = HashMap::new();
        for grant in self.grants.values() {
            let Some(authored_at_ms) = grant.authored_at_ms else {
                continue;
            };
            let order = grant.order();
            if newest
                .get(&grant.body.grantee)
                .is_some_and(|(held, _)| *held >= order)
            {
                continue;
            }
            let entry = NewestGrant {
                entry_hash: grant.entry_hash,
                lamport: grant.position.lamport,
                authored_at_ms,
                body: grant.body.clone(),
            };
            newest.insert(grant.body.grantee, (order, entry));
        }
        let mut found: Vec<(OrderKey, NewestGrant)> = newest.into_values().collect();
        found.sort_by_key(|(order, _)| *order);
        found.into_iter().map(|(_, grant)| grant).collect()
    }

    /// The newest grants that an owner device renews at `now`.
    #[must_use]
    pub fn due_renewals(&self, now: u64) -> Vec<NewestGrant> {
        self.newest()
            .into_iter()
            .filter(|grant| grant.due_at(now))
            .collect()
    }

    /// Hash and lamport of every grant, ascending by hash, for `seen_heads`.
    #[must_use]
    pub fn hashes(&self) -> Vec<(EntryHash, u64)> {
        let mut hashes: Vec<(EntryHash, u64)> = self
            .grants
            .values()
            .map(|grant| (grant.entry_hash, grant.position.lamport))
            .collect();
        hashes.sort_by_key(|(hash, _)| *hash);
        hashes
    }

    /// Every member that any grant let deposit on its own stream, ended or not:
    /// submit members keep proposal streams the owner decides, and write members
    /// keep discoverable direct streams.
    #[must_use]
    pub fn proposers(&self) -> BTreeSet<NodeKey> {
        self.grants
            .values()
            .filter_map(|grant| match grant.body.grantee {
                Grantee::Member(key) if matches!(grant.body.role, Role::Submit | Role::Write) => {
                    Some(key)
                }
                _ => None,
            })
            .collect()
    }

    /// The role of `node` at `at_ms`: the owner holds `write`; anyone else the
    /// strongest grant in force, or public read when in force.
    #[must_use]
    pub fn role_of(&self, owner: Option<NodeKey>, node: &NodeKey, at_ms: u64) -> Option<Role> {
        if owner == Some(*node) {
            return Some(Role::Write);
        }
        self.state.reader_role_at(node, at_ms)
    }
}

/// Whether a member with this role may sign proposals.
#[must_use]
pub fn may_propose(role: Option<Role>) -> bool {
    matches!(role, Some(Role::Submit))
}

/// The record state a proposal expects. `W` names the write that won the
/// record: a node names it by the stamp its store keeps for the record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProposalBase<W> {
    /// The record does not exist.
    Absent,
    /// The write that won the live record. `None` names no write, so it never
    /// matches.
    Record(Option<W>),
}

/// Whether the owner incorporates a proposal. `role` is the proposer's role at
/// the proposal's order value; `winner` is the live record's winning write and
/// its creator. A `submit` grant may create a record and change one it created.
/// The expected state must be the one the owner's store holds. A `write` grant
/// publishes directly and does not sign new proposals, but an already-admitted
/// proposal signed under `submit` remains eligible if the member was promoted
/// to `write` with an overlapping window.
#[must_use]
pub fn proposal_may_write<W: PartialEq>(
    role: Option<Role>,
    proposer: &NodeKey,
    expected: ProposalBase<W>,
    winner: Option<(W, NodeKey)>,
) -> bool {
    if !matches!(role, Some(Role::Submit | Role::Write)) {
        return false;
    }
    match (expected, winner) {
        (ProposalBase::Absent, None) => true,
        (ProposalBase::Record(Some(want)), Some((have, creator))) => {
            want == have && creator == *proposer
        }
        _ => false,
    }
}

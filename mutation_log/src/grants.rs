//! Folded grant state.

use std::collections::BTreeMap;

use crate::accept::position_of;
use crate::entry::{GrantBody, IncorporatedFrom, SignedEntry};
use crate::ids::{EntryHash, NodeKey};
use crate::kinds::{Grantee, Role};
use crate::payload::RecordPosition;

/// Effective role for one grantee after folding publisher grant entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GrantState {
    /// Per-member role (absent = no grant).
    members: BTreeMap<NodeKey, Role>,
    /// Public-read (`any`) role; only `Read` is valid when present.
    any: Option<Role>,
    /// End (`until_ms`, exclusive) of each member's current grant. Absent: it never ends.
    ends: BTreeMap<NodeKey, u64>,
    /// End of the public-read grant. Absent: it never ends.
    any_end: Option<u64>,
}

/// Whether a grant with this end is in force at `at_ms`.
fn in_force(end: Option<u64>, at_ms: u64) -> bool {
    match end {
        None => true,
        Some(end) => at_ms < end,
    }
}

impl GrantState {
    /// Empty grant table (owner still authorized separately).
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Effective role for `node_key` (None if never granted / revoked).
    #[must_use]
    pub fn role_of(&self, node_key: &NodeKey) -> Option<Role> {
        self.members
            .get(node_key)
            .copied()
            .filter(|r| *r != Role::Revoked)
    }

    /// Named member role or public read, accounting for explicit removal.
    #[must_use]
    pub fn reader_role(&self, node_key: &NodeKey) -> Option<Role> {
        Role::reader_role(
            self.members.get(node_key).copied(),
            self.any == Some(Role::Read),
        )
    }

    /// Whether a non-publisher can read the database.
    #[must_use]
    pub fn may_read(&self, node_key: &NodeKey) -> bool {
        self.reader_role(node_key).is_some()
    }

    /// End (`until_ms`) of `node_key`'s current grant. `None`: no end, or no grant.
    #[must_use]
    pub fn grant_end(&self, node_key: &NodeKey) -> Option<u64> {
        self.ends.get(node_key).copied()
    }

    /// [`Self::role_of`] at `at_ms`: `None` once the member's grant has ended.
    #[must_use]
    pub fn role_at(&self, node_key: &NodeKey, at_ms: u64) -> Option<Role> {
        self.role_of(node_key)
            .filter(|_| in_force(self.grant_end(node_key), at_ms))
    }

    /// [`Self::reader_role`] at `at_ms`. An ended member grant falls back to public read;
    /// an explicit revoke still overrides it.
    #[must_use]
    pub fn reader_role_at(&self, node_key: &NodeKey, at_ms: u64) -> Option<Role> {
        let named = match self.members.get(node_key).copied() {
            Some(Role::Revoked) => Some(Role::Revoked),
            Some(role) if in_force(self.grant_end(node_key), at_ms) => Some(role),
            _ => None,
        };
        let public = self.any == Some(Role::Read) && in_force(self.any_end, at_ms);
        Role::reader_role(named, public)
    }

    /// Whether a non-publisher can read the database at `at_ms`.
    #[must_use]
    pub fn may_read_at(&self, node_key: &NodeKey, at_ms: u64) -> bool {
        self.reader_role_at(node_key, at_ms).is_some()
    }

    /// Members and their folded roles, ascending by node key.
    /// Includes `Role::Revoked` so owners can see who was removed; auth still
    /// uses [`Self::role_of`], which treats revoked as no grant.
    pub fn members(&self) -> impl Iterator<Item = (NodeKey, Role)> + '_ {
        self.members.iter().map(|(key, role)| (*key, *role))
    }

    /// Public-read role when `any` is granted.
    #[must_use]
    pub fn any_role(&self) -> Option<Role> {
        self.any
    }

    /// Apply one grant entry in merge order. Equal lamport: revoked wins.
    pub fn apply_grant(&mut self, position: RecordPosition, body: &GrantBody) {
        let _ = position; // ordering is the caller's responsibility
        match body.grantee {
            Grantee::Any => match body.role {
                Role::Read => {
                    self.any = Some(Role::Read);
                    self.any_end = body.until_ms;
                }
                Role::Revoked => {
                    self.any = None;
                    self.any_end = None;
                }
                Role::Submit | Role::Write => {}
            },
            Grantee::Member(key) => {
                let prev = self.members.get(&key).copied();
                let next = pick_role(prev, body.role);
                // Keep revoked rows so the owner grants view can list them.
                // role_of filters Revoked.
                self.members.insert(key, next);
                // The grant applied last is the member's current grant, and its end with it.
                match body.until_ms {
                    Some(end) if next != Role::Revoked => {
                        self.ends.insert(key, end);
                    }
                    _ => {
                        self.ends.remove(&key);
                    }
                }
            }
        }
    }

    /// Rebuild grant state from every accepted publisher grant body.
    ///
    /// Sorts by `lamport`, revoke-wins tie rank, then `(node_key, device_id)`,
    /// and applies in that order. Call after each accepted publisher grant.
    #[must_use]
    pub fn rebuild_from<'a>(
        grants: impl IntoIterator<Item = (RecordPosition, &'a GrantBody)>,
    ) -> Self {
        let mut list: Vec<(RecordPosition, &GrantBody)> = grants.into_iter().collect();
        sort_grants(&mut list);
        let mut folded = Self::empty();
        for (pos, body) in list {
            folded.apply_grant(pos, body);
        }
        folded
    }

    /// Fold a grant window from publisher entries named by `seen_heads` only.
    ///
    /// Starts empty (does not inherit `self`).
    pub fn fold_window_from_seen<'s>(
        seen: &[EntryHash],
        lookup: impl Fn(&EntryHash) -> Option<&'s AcceptedMeta>,
    ) -> Self {
        let grants = seen.iter().filter_map(|h| {
            let meta = lookup(h)?;
            if !meta.is_publisher {
                return None;
            }
            meta.grant_body.as_ref().map(|body| (meta.position, body))
        });
        Self::rebuild_from(grants)
    }
}

fn sort_grants(grants: &mut [(RecordPosition, &GrantBody)]) {
    grants.sort_by(|a, b| {
        a.0.lamport
            .cmp(&b.0.lamport)
            .then_with(|| grant_tie_rank(a.1.role).cmp(&grant_tie_rank(b.1.role)))
            .then_with(|| (a.0.node_key, a.0.device_id).cmp(&(b.0.node_key, b.0.device_id)))
    });
}

pub(crate) fn grant_tie_rank(role: Role) -> u8 {
    // Lower sorts first; apply revoked last so it wins.
    match role {
        Role::Write => 0,
        Role::Submit => 1,
        Role::Read => 2,
        Role::Revoked => 3,
    }
}

fn pick_role(prev: Option<Role>, next: Role) -> Role {
    match (prev, next) {
        (_, Role::Revoked) => Role::Revoked,
        (Some(Role::Revoked), r) => r,
        (_, n) => n,
    }
}

/// Metadata retained for each accepted entry (enough for AcceptEntry deps).
#[derive(Clone, Debug)]
pub struct AcceptedMeta {
    /// LWW / grant position.
    pub position: RecordPosition,
    /// True when the writer is the birth owner (publisher stream).
    pub is_publisher: bool,
    /// Kind was grant; body retained for folding.
    pub grant_body: Option<GrantBody>,
    /// The identity of a data proposal, which an incorporation must name.
    /// `None` for every other kind.
    pub proposal: Option<IncorporatedFrom>,
    /// The full entry, when the holder keeps it. A verified history keeps every
    /// entry; a node that keeps only rows for the entries it cites does not.
    pub entry: Option<SignedEntry>,
}

impl AcceptedMeta {
    /// The metadata of an accepted entry, keeping the entry itself.
    #[must_use]
    pub fn of(entry: SignedEntry, is_publisher: bool) -> Self {
        let grant_body = match &entry {
            SignedEntry::Grant { body, .. } => Some(body.clone()),
            _ => None,
        };
        Self {
            position: position_of(&entry),
            is_publisher,
            grant_body,
            proposal: IncorporatedFrom::of_proposal(&entry),
            entry: Some(entry),
        }
    }
}

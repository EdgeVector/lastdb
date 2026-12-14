//! Folded grant state.
//!
//! Grants only add. A grantee holds, at any moment, the strongest role among its
//! grants still in force. Every grant has a grant end (`until_ms`); no entry
//! ends, shortens or narrows a grant. Renewal is a later grant with a later end.
//! The fold is a union, so the order in which grants arrive does not matter.

use std::collections::BTreeMap;

use crate::accept::position_of;
use crate::entry::{GrantBody, SignedEntry};
use crate::ids::{EntryHash, NodeKey};
use crate::kinds::StreamKind;
use crate::kinds::{Grantee, Role};
use crate::payload::RecordPosition;

/// Latest end (`until_ms`, exclusive) of one grantee's grants of each role.
type Ends = BTreeMap<Role, u64>;

/// Union of the publisher's grant entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GrantState {
    /// Per-member grants, by role.
    members: BTreeMap<NodeKey, Ends>,
    /// Public read: the latest end of the `any` read grants.
    any: Option<u64>,
}

/// Whether a grant with this end is in force at `at_ms`.
fn in_force(end: u64, at_ms: u64) -> bool {
    at_ms < end
}

impl GrantState {
    /// Empty grant table (owner still authorized separately).
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Strongest role ever granted to `node_key`, whether or not it has ended.
    /// Use [`Self::role_at`] for access.
    #[must_use]
    pub fn role_of(&self, node_key: &NodeKey) -> Option<Role> {
        self.members.get(node_key)?.keys().next_back().copied()
    }

    /// Strongest role of `node_key` in force at `at_ms`.
    #[must_use]
    pub fn role_at(&self, node_key: &NodeKey, at_ms: u64) -> Option<Role> {
        self.members
            .get(node_key)?
            .iter()
            .rev()
            .find(|(_, end)| in_force(**end, at_ms))
            .map(|(role, _)| *role)
    }

    /// Latest end among `node_key`'s grants of `role` or stronger. `None`: no such grant.
    #[must_use]
    pub fn end_of(&self, node_key: &NodeKey, role: Role) -> Option<u64> {
        self.members
            .get(node_key)?
            .range(role..)
            .map(|(_, end)| *end)
            .max()
    }

    /// Latest end of the public read grants. `None`: `any` was never granted.
    #[must_use]
    pub fn any_end(&self) -> Option<u64> {
        self.any
    }

    /// Named member role, or public read, ignoring ends.
    #[must_use]
    pub fn reader_role(&self, node_key: &NodeKey) -> Option<Role> {
        self.role_of(node_key).or(self.any.map(|_| Role::Read))
    }

    /// Named member role or public read in force at `at_ms`.
    #[must_use]
    pub fn reader_role_at(&self, node_key: &NodeKey, at_ms: u64) -> Option<Role> {
        let public = self.any.is_some_and(|end| in_force(end, at_ms));
        self.role_at(node_key, at_ms)
            .or(public.then_some(Role::Read))
    }

    /// Whether a non-publisher was ever granted read, ignoring ends.
    #[must_use]
    pub fn may_read(&self, node_key: &NodeKey) -> bool {
        self.reader_role(node_key).is_some()
    }

    /// Whether a non-publisher can read the database at `at_ms`.
    #[must_use]
    pub fn may_read_at(&self, node_key: &NodeKey, at_ms: u64) -> bool {
        self.reader_role_at(node_key, at_ms).is_some()
    }

    /// Members and their strongest role ever granted, ascending by node key.
    pub fn members(&self) -> impl Iterator<Item = (NodeKey, Role)> + '_ {
        self.members
            .keys()
            .filter_map(|key| Some((*key, self.role_of(key)?)))
    }

    /// Whether any named member was ever granted write (direct streams and files).
    #[must_use]
    pub fn has_writer(&self) -> bool {
        self.members
            .values()
            .any(|ends| ends.contains_key(&Role::Write))
    }

    /// Members and their strongest role in force at `at_ms`, ascending by node key.
    pub fn members_at(&self, at_ms: u64) -> impl Iterator<Item = (NodeKey, Role)> + '_ {
        self.members
            .keys()
            .filter_map(move |key| Some((*key, self.role_at(key, at_ms)?)))
    }

    /// Public-read role when `any` was granted, ignoring its end.
    #[must_use]
    pub fn any_role(&self) -> Option<Role> {
        self.any.map(|_| Role::Read)
    }

    /// Public-read role in force at `at_ms`.
    #[must_use]
    pub fn any_role_at(&self, at_ms: u64) -> Option<Role> {
        self.any
            .filter(|end| in_force(*end, at_ms))
            .map(|_| Role::Read)
    }

    /// Add one grant entry. Grants only add, so order does not matter.
    pub fn apply_grant(&mut self, body: &GrantBody) {
        self.raise(body.grantee, body.role, body.until_ms);
    }

    /// Add one grant as its three deciding values: the rule of [`Self::apply_grant`], for a
    /// holder that keeps folded rows and not grant entries. Each `(grantee, role)` keeps the
    /// latest end it was given.
    pub fn raise(&mut self, grantee: Grantee, role: Role, until_ms: u64) {
        match grantee {
            Grantee::Any => {
                // Public grants are read only; `check_grant` refuses any other role.
                if role == Role::Read {
                    self.any = Some(self.any.map_or(until_ms, |end| end.max(until_ms)));
                }
            }
            Grantee::Member(key) => {
                let ends = self.members.entry(key).or_default();
                let end = ends.entry(role).or_insert(until_ms);
                *end = (*end).max(until_ms);
            }
        }
    }

    /// The folded rows: each `(grantee, role)` with the latest end of its grants. Feeding them
    /// to [`Self::raise`] rebuilds this state.
    pub fn rows(&self) -> impl Iterator<Item = (Grantee, Role, u64)> + '_ {
        let any = self.any.map(|end| (Grantee::Any, Role::Read, end));
        let members = self.members.iter().flat_map(|(key, ends)| {
            ends.iter()
                .map(|(role, end)| (Grantee::Member(*key), *role, *end))
        });
        any.into_iter().chain(members)
    }

    /// Union of every accepted publisher grant body.
    #[must_use]
    pub fn rebuild_from<'a>(grants: impl IntoIterator<Item = &'a GrantBody>) -> Self {
        let mut folded = Self::empty();
        for body in grants {
            folded.apply_grant(body);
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
            meta.grant_body.as_ref()
        });
        Self::rebuild_from(grants)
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
    /// True for a data proposal: an owner write may accept it by its entry id.
    pub proposal: bool,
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
            proposal: matches!(&entry, SignedEntry::Data { body, .. } if body.stream == StreamKind::Proposal),
            entry: Some(entry),
        }
    }
}

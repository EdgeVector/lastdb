//! Per-database publisher and folded grant state, derived from signed birth/grant entries.
//! Grants only add: the fold is a union, and a grant ends only when its `until_ms` passes.

use std::collections::HashMap;

use mutation_log::{DatabaseId, GrantState, NodeKey, Role, SignedEntry};

pub(crate) use mutation_log::VerifiedBirth as Birth;

use crate::store::now_ms;

struct DbGrants {
    birth: Birth,
    state: GrantState,
}

/// Grant index for every database this relay has seen a verified birth for.
#[derive(Default)]
pub(crate) struct GrantIndex {
    dbs: HashMap<DatabaseId, DbGrants>,
}

impl GrantIndex {
    pub(crate) fn birth(&self, db: &DatabaseId) -> Option<Birth> {
        self.dbs.get(db).map(|d| d.birth)
    }

    /// Strongest member role of `key` in force by this relay's clock: `None` once every
    /// grant's `until_ms` has passed.
    pub(crate) fn role_of(&self, db: &DatabaseId, key: &NodeKey) -> Option<Role> {
        self.dbs.get(db)?.state.role_at(key, now_ms())
    }

    /// A member grant or the public read grant in force by this relay's clock. A grant whose
    /// `until_ms` has passed gives no read.
    pub(crate) fn may_read(&self, db: &DatabaseId, key: &NodeKey) -> bool {
        self.dbs
            .get(db)
            .is_some_and(|db| db.state.may_read_at(key, now_ms()))
    }

    /// Record a verified birth. The first verified birth for a database wins.
    pub(crate) fn install_birth(&mut self, db: DatabaseId, birth: Birth) {
        self.dbs.entry(db).or_insert_with(|| DbGrants {
            birth,
            state: GrantState::empty(),
        });
    }

    /// Fold one verified publisher grant entry. The union makes a replay idempotent.
    pub(crate) fn apply_grant(&mut self, db: &DatabaseId, entry: &SignedEntry) {
        let (Some(dbg), SignedEntry::Grant { body, .. }) = (self.dbs.get_mut(db), entry) else {
            return;
        };
        dbg.state.apply_grant(body);
    }
}

//! Per-database publisher and folded grant state, derived from signed birth/grant entries.
//! Grants only add: the fold is a union, and a grant ends only when its `until_ms` passes.
//! What the birth and the grants admit is `mutation_log::admit`, asked in `gate.rs`.

use std::collections::HashMap;

use mutation_log::{DatabaseId, GrantState, SignedEntry};

pub(crate) use mutation_log::VerifiedCreation as Birth;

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

    /// The folded grants of `db`. `None`: no verified birth yet, so no grants.
    pub(crate) fn grants(&self, db: &DatabaseId) -> Option<&GrantState> {
        self.dbs.get(db).map(|d| &d.state)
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

    /// Forget `db`: `database.reset` erased it, so its next birth is a first birth again.
    pub(crate) fn forget(&mut self, db: &DatabaseId) {
        self.dbs.remove(db);
    }
}

//! Per-database owner and folded grant state, from the signed creations and the registered grants.
//! Grants only add: the fold is a union, and a grant ends only when its `until_ms` passes.
//! What the creation and the grants admit is `mutation_log::admit`, asked in `gate.rs`.

use std::collections::HashMap;

use mutation_log::{DatabaseId, GrantState, Grantee, Role};

pub(crate) use mutation_log::VerifiedCreation as Creation;

struct DbGrants {
    creation: Creation,
    state: GrantState,
}

/// Grant index for every database this relay has seen a verified creation for.
#[derive(Default)]
pub(crate) struct GrantIndex {
    dbs: HashMap<DatabaseId, DbGrants>,
}

impl GrantIndex {
    pub(crate) fn owned_by(&self, signer: &mutation_log::NodeKey) -> Vec<String> {
        self.dbs
            .iter()
            .filter(|(_, db)| db.creation.owner == *signer)
            .map(|(id, _)| id.to_hex())
            .collect()
    }

    pub(crate) fn creation(&self, db: &DatabaseId) -> Option<Creation> {
        self.dbs.get(db).map(|d| d.creation)
    }

    /// The folded grants of `db`. `None`: no verified creation yet, so no grants.
    pub(crate) fn grants(&self, db: &DatabaseId) -> Option<&GrantState> {
        self.dbs.get(db).map(|d| &d.state)
    }

    /// Record a verified creation. The first verified creation for a database wins.
    pub(crate) fn install_creation(&mut self, db: DatabaseId, creation: Creation) {
        self.dbs.entry(db).or_insert_with(|| DbGrants {
            creation,
            state: GrantState::empty(),
        });
    }

    /// Fold one grant that the owner registered with Direct Sync.
    pub(crate) fn raise(&mut self, db: &DatabaseId, grantee: Grantee, role: Role, until_ms: u64) {
        if let Some(dbg) = self.dbs.get_mut(db) {
            dbg.state.raise(grantee, role, until_ms);
        }
    }
}

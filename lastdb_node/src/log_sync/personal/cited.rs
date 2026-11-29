//! The rows a member replica keeps about the entries that later entries cite.
//!
//! A member does not keep the owner's entries. It keeps, as signed-log rows under
//! `share/`, only what verifying the entries after them needs. Each row commits in
//! the transaction that writes the head row of the entry it describes, so after a
//! restart the rows and the head rows agree.
//!
//! - `share/cited/birth`: the signed birth, which names the owner.
//! - `share/cited/<hash>`: the header stub of an owner grant or of a member
//!   proposal: its position, the grant body, the proposal identity. Owner entries
//!   cite the birth, grants and proposals, and no other entry.
//! - `share/grant/<grantee>/<hash>`: each owner grant, folded for the roles.
//! - `share/decided/<hash>`: `published` or `not_accepted`, for a proposal of this node.
//! - `share/relays`: the owner's relay list.

use std::collections::{BTreeSet, HashMap};

use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::SchemaError;
use mutation_log::{
    AcceptedMeta, DeviceId, EntryHash, GrantBody, GrantState, Grantee, IncorporatedFrom, NodeKey,
    RecordPosition, Role, SignedEntry,
};
use serde::{Deserialize, Serialize};

use super::Ctx;

/// The row of the signed birth.
pub(super) const BIRTH: &str = "share/cited/birth";
/// The row of the owner's relay list.
pub(super) const RELAYS: &str = "share/relays";
const CITED: &str = "share/cited/";
const GRANTS: &str = "share/grant/";
const DECIDED: &str = "share/decided/";
const PAGE: usize = 1000;

/// What a later entry needs of an entry it cites.
#[derive(Serialize, Deserialize)]
struct Stub {
    lamport: u64,
    node_key: NodeKey,
    device_id: DeviceId,
    publisher: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    grant: Option<GrantBody>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    proposal: Option<IncorporatedFrom>,
}

impl Stub {
    fn of(meta: &AcceptedMeta) -> Self {
        Self {
            lamport: meta.position.lamport,
            node_key: meta.position.node_key,
            device_id: meta.position.device_id,
            publisher: meta.is_publisher,
            grant: meta.grant_body.clone(),
            proposal: meta.proposal.clone(),
        }
    }

    fn position(&self) -> RecordPosition {
        RecordPosition {
            lamport: self.lamport,
            node_key: self.node_key,
            device_id: self.device_id,
        }
    }

    fn meta(self) -> AcceptedMeta {
        AcceptedMeta {
            position: self.position(),
            is_publisher: self.publisher,
            grant_body: self.grant,
            proposal: self.proposal,
            entry: None,
        }
    }

    fn row(&self, key: String) -> Result<LogRow, String> {
        let value = serde_json::to_vec(self).map_err(|_| "cannot encode a cited row".to_owned())?;
        Ok(LogRow {
            key,
            value: Some(value),
        })
    }
}

fn decode(bytes: &[u8]) -> Result<Stub, String> {
    serde_json::from_slice(bytes).map_err(|_| "a cited row of this database is not valid".into())
}

fn failed(error: &SchemaError) -> String {
    format!("the rows of a shared database could not be read: {error}")
}

/// The stub row of an entry that later entries may cite.
pub(super) fn cited_row(hash: &EntryHash, meta: &AcceptedMeta) -> Result<LogRow, String> {
    Stub::of(meta).row(format!("{CITED}{}", hash.to_hex()))
}

/// The grant row of an owner grant.
pub(super) fn grant_row(hash: &EntryHash, meta: &AcceptedMeta) -> Result<LogRow, String> {
    let grantee = match meta.grant_body.as_ref().map(|body| body.grantee) {
        Some(Grantee::Any) => "any".to_owned(),
        Some(Grantee::Member(key)) => key.to_hex(),
        None => return Err("a grant row needs a grant entry".into()),
    };
    Stub::of(meta).row(format!("{GRANTS}{grantee}/{}", hash.to_hex()))
}

/// The row that names the owner's decision on a proposal of this node.
pub(super) fn decided_row(proposal: &EntryHash, outcome: &str) -> LogRow {
    LogRow {
        key: format!("{DECIDED}{}", proposal.to_hex()),
        value: Some(outcome.as_bytes().to_vec()),
    }
}

/// The cited entries among `hashes` that this node holds, by hash. The birth
/// comes from the context; every other one from its row.
pub(super) async fn load(
    ctx: &Ctx<'_>,
    hashes: &[EntryHash],
) -> Result<HashMap<EntryHash, AcceptedMeta>, String> {
    let manager = ctx.store.mutation_manager();
    let wanted: Vec<EntryHash> = hashes
        .iter()
        .filter(|hash| **hash != ctx.birth_hash)
        .copied()
        .collect();
    let found = manager
        .in_replay_read_scope(async {
            let mut found = Vec::with_capacity(wanted.len());
            for hash in &wanted {
                let key = format!("{CITED}{}", hash.to_hex());
                found.push((*hash, manager.signed_log_row(&key).await?));
            }
            Ok::<_, SchemaError>(found)
        })
        .await
        .map_err(|error| failed(&error))?;
    let mut metas = HashMap::with_capacity(found.len() + 1);
    metas.insert(ctx.birth_hash, ctx.birth.clone());
    for (hash, value) in found {
        if let Some(bytes) = value {
            metas.insert(hash, decode(&bytes)?.meta());
        }
    }
    Ok(metas)
}

/// The signed birth this replica holds, once it learned it.
pub(super) async fn birth(store: &FoldDB) -> Result<Option<SignedEntry>, String> {
    let Some(bytes) = store
        .mutation_manager()
        .signed_log_row(BIRTH)
        .await
        .map_err(|error| failed(&error))?
    else {
        return Ok(None);
    };
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| "the birth row of this database is not valid".into())
}

async fn grant_stubs(store: &FoldDB) -> Result<Vec<Stub>, String> {
    let manager = store.mutation_manager();
    let mut stubs = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = manager
            .signed_log_rows(GRANTS, after.as_deref(), PAGE)
            .await
            .map_err(|error| failed(&error))?;
        let full = page.len() == PAGE;
        for (key, value) in page {
            stubs.push(decode(&value)?);
            after = Some(key);
        }
        if !full {
            return Ok(stubs);
        }
    }
}

/// The grants of the database, folded as the owner's history folds them.
pub(super) async fn grant_state(store: &FoldDB) -> Result<GrantState, String> {
    let stubs = grant_stubs(store).await?;
    Ok(GrantState::rebuild_from(stubs.iter().filter_map(|stub| {
        stub.grant.as_ref().map(|body| (stub.position(), body))
    })))
}

/// The key (hex) of every member that any grant let propose. Their streams hold
/// the proposals that the owner's decisions cite.
pub(super) async fn proposers(store: &FoldDB) -> Result<BTreeSet<String>, String> {
    let stubs = grant_stubs(store).await?;
    Ok(stubs
        .iter()
        .filter_map(|stub| match stub.grant.as_ref() {
            Some(GrantBody {
                grantee: Grantee::Member(key),
                role: Role::Submit | Role::Write,
                ..
            }) => Some(key.to_hex()),
            _ => None,
        })
        .collect())
}

/// The device id (hex) of every device of `owner` that signed a grant.
pub(super) async fn grant_devices(
    store: &FoldDB,
    owner: NodeKey,
) -> Result<BTreeSet<String>, String> {
    let stubs = grant_stubs(store).await?;
    Ok(stubs
        .iter()
        .filter(|stub| stub.node_key == owner)
        .map(|stub| stub.device_id.to_hex())
        .collect())
}

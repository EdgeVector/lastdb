//! What a record write becomes on the embedded node, by what this node's key holds.
//!
//! The same question the app API's write call asks (`log_sync::write_path`): the owner
//! writes directly; a member with a `write` grant commits and cites the grant; a member
//! with a `submit` grant signs a proposal, and an owner device decides it (a comment or a
//! reaction the member created is accepted by the record rule). The document of a proposal
//! is the app API's (`exec::app_api::propose`): one mutation, no file.

use std::collections::HashMap;

use fold_db::fold_db_core::FoldDB;
use fold_db::record_replacement::RecordTarget;
use fold_db::schema::types::{CasExpectation, Mutation, MutationType};
use mutation_log::{
    ExpectAbsent, ExpectRevision, ProposalChange, ProposalDocument, ProposalKey, ProposalKind,
};

use super::social;

use crate::host::Host;
use crate::log_sync::WritePath;

/// What became of a write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteResult {
    /// The record is stored, at this revision.
    Applied { revision: String },
    /// This node may only propose here. An owner device decides it, and
    /// [`super::Node::write_status`] says how.
    Pending { mutation_id: String },
}

/// What became of a delete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeleteResult {
    /// The key held no live record.
    NotFound,
    Deleted,
    /// As [`WriteResult::Pending`].
    Pending {
        mutation_id: String,
    },
}

/// What became of a write that waits for the owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteState {
    /// Not decided, or the decision has not arrived.
    Pending,
    /// The owner took it. Final.
    Published,
    /// The owner did not take it. Final.
    NotAccepted,
    /// This node proposed nothing under that id.
    Unknown,
}

impl super::Node {
    /// What became of a write that [`WriteResult::Pending`] named. It reads this node's own
    /// store: the owner's decision arrives with a sync.
    ///
    /// # Errors
    ///
    /// There is no such database, `mutation_id` is not an id, or the read failed.
    pub fn write_status(&self, database: &str, mutation_id: &str) -> Result<WriteState, String> {
        let mutation =
            uuid::Uuid::parse_str(mutation_id).map_err(|_| "a mutation id is a UUID".to_owned())?;
        self.with_host(|host| {
            let id = id_of(host, database)?;
            let status = self
                .runtime()
                .block_on(crate::log_sync::write_status(host, &id, &mutation))
                .map_err(|error| error.to_string())?;
            Ok(match status {
                "published" => WriteState::Published,
                "not_accepted" => WriteState::NotAccepted,
                "unknown" => WriteState::Unknown,
                _ => WriteState::Pending,
            })
        })
    }
}

/// How this node commits a write in one database.
pub(super) enum Path {
    /// Commit in the store. The note, when present, cites the member's write grant.
    Commit(Option<Vec<u8>>),
    /// Sign a proposal for an owner device to decide.
    Propose,
}

/// What `admit` lets this node do with a record write in `database`.
pub(super) async fn path(host: &Host, database: &str, store: &FoldDB) -> Result<Path, String> {
    let id = id_of(host, database)?;
    // A database that waits for a newer LastDB refuses every local write on this device.
    if let Some(unknown) = crate::log_sync::write_refusal(host, &id).await? {
        return Err(crate::database_author::paused_refusal(&unknown));
    }
    match crate::log_sync::write_path(host, &id, store).await? {
        WritePath::Direct => Ok(Path::Commit(None)),
        WritePath::MemberDirect(grant) => grant
            .encode()
            .map(|note| Path::Commit(Some(note)))
            .map_err(|_| "could not encode the write grant".to_owned()),
        WritePath::Propose => Ok(Path::Propose),
        WritePath::Neither => Err("this node holds no permission to write in this database".into()),
    }
}

/// Sign `mutation` as a proposal to `database`. Returns its mutation id.
pub(super) async fn propose(
    host: &Host,
    database: &str,
    mutation: &Mutation,
    has_file: bool,
) -> Result<String, String> {
    if has_file {
        return Err(
            "this node may only propose changes to this database, and a proposal \
                    carries no file"
                .into(),
        );
    }
    let record = || {
        mutation
            .record_fields
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    };
    let revision = |revision: &String| ExpectRevision::Revision {
        revision: revision.clone(),
    };
    let change = match (&mutation.mutation_type, &mutation.expected) {
        (MutationType::Create, _) => ProposalChange::Create {
            expected: ExpectAbsent::Absent,
            record: record(),
        },
        (MutationType::Replace, CasExpectation::Revision { revision: at }) => {
            ProposalChange::Replace {
                expected: revision(at),
                record: record(),
            }
        }
        (MutationType::Delete, CasExpectation::Revision { revision: at }) => {
            ProposalChange::Delete {
                expected: revision(at),
            }
        }
        _ => return Err("a replace or a delete names the revision it expects".into()),
    };
    let Some(hash) = mutation.key_value.hash.clone() else {
        return Err("a proposal names the hash of its key".into());
    };
    let document = ProposalDocument {
        kind: ProposalKind::Mutation,
        schema: mutation.schema_name.clone(),
        key_value: ProposalKey {
            hash,
            range: mutation.key_value.range.clone(),
        },
        change,
    };
    let bytes =
        serde_json::to_vec(&document).map_err(|_| "cannot encode the proposal".to_owned())?;
    let id = id_of(host, database)?;
    let proposal = uuid::Uuid::new_v4();
    crate::log_sync::submit_share_write(host, &id, &proposal, &bytes)
        .await
        .map_err(|error| error.to_string())?;
    Ok(proposal.to_string())
}

fn id_of(host: &Host, database: &str) -> Result<String, String> {
    host.owned
        .id_of(database)
        .ok_or_else(|| format!("no database {database}"))
}

/// Delete the live record at this key: the owner's delete commits, a member's delete of
/// a record it created is a proposal.
pub(super) async fn delete(
    host: &Host,
    database: &str,
    schema: &str,
    hash: &str,
    range: Option<&str>,
) -> Result<DeleteResult, String> {
    let store = social::opened(host, database, schema).await?;
    let key = social::address(&store, schema, hash, range).await?;
    let Some(live) = social::read_live(&store, schema, &key).await? else {
        return Ok(DeleteResult::NotFound);
    };
    let mut mutation = Mutation::with_uuid(
        uuid::Uuid::new_v4().to_string(),
        RecordTarget {
            schema: schema.to_owned(),
            key,
        },
        HashMap::new(),
        MutationType::Delete,
        CasExpectation::Revision {
            revision: live.revision,
        },
    );
    match path(host, database, &store).await? {
        Path::Commit(note) => mutation.log_note = note,
        Path::Propose => {
            let mutation_id = propose(host, database, &mutation, false).await?;
            return Ok(DeleteResult::Pending { mutation_id });
        }
    }
    store
        .mutation_manager()
        .write_mutations_receipt(vec![mutation])
        .await
        .map_err(|error| error.to_string())?;
    Ok(DeleteResult::Deleted)
}

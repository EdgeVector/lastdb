//! The record rule of a proposal (layer 2), with its inputs built one way.
//!
//! The rule itself is `mutation_log::proposal_may_write`. An owner device runs
//! it when it decides a proposal (`incorporate`). A member's device runs it on
//! its own proposal before it signs it (`proposal::submit`), from what its own
//! replica holds, so a proposal the owner would not accept is refused at once
//! and never sent. Both sides read the live record and name the expected state
//! here, so their answers cannot drift. The member's answer is a prediction:
//! the record can change before the owner decides.

use fold_db::fold_db_core::mutation_manager::ReplayStamp;
use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::KeyValue;
use mutation_log::{
    may_propose, proposal_may_write, AbsentTag, GrantBook, IntentExpected, IntentStamp, NodeKey,
    ProposalBase, Role, StampTag,
};

/// The record state a proposal expects.
pub(in crate::log_sync) enum Expect {
    Absent,
    /// The stamp of the write that won the live record. `None` names no write,
    /// so it never matches.
    Stamp(Option<ReplayStamp>),
}

impl Expect {
    /// The expected state as a signed intent names it.
    pub(in crate::log_sync) fn to_intent(&self) -> IntentExpected {
        match self {
            Self::Absent => IntentExpected::Absent {
                kind: AbsentTag::Absent,
            },
            Self::Stamp(stamp) => IntentExpected::Stamp {
                stamp: stamp.as_ref().map(|stamp| IntentStamp {
                    ordering_ms: stamp.ordering_ms,
                    writer_device: stamp.writer_device.clone(),
                    writer_key: stamp.writer_key.clone(),
                    writer_seq: stamp.writer_seq,
                }),
                kind: StampTag::Stamp,
            },
        }
    }

    /// The expected state a signed intent names.
    pub(in crate::log_sync) fn from_intent(expected: IntentExpected) -> Self {
        match expected {
            IntentExpected::Absent { .. } => Self::Absent,
            IntentExpected::Stamp { stamp, .. } => Self::Stamp(stamp.map(|stamp| ReplayStamp {
                ordering_ms: stamp.ordering_ms,
                writer_key: stamp.writer_key,
                writer_device: stamp.writer_device,
                writer_seq: stamp.writer_seq,
                extra: disk_format::dto_store::UnknownMembers::new(),
            })),
        }
    }
}

/// The live record a proposal targets, as this node's store holds it.
pub(in crate::log_sync) struct Live {
    /// This node's revision of the record.
    pub(in crate::log_sync) revision: String,
    /// The stamp of the write that won the record, the same on every node.
    stamp: Option<ReplayStamp>,
    /// The node that created the record (`created_by`).
    creator: NodeKey,
}

impl Live {
    /// The expected state that names this record as it is now.
    pub(super) fn as_expected(&self) -> Expect {
        Expect::Stamp(self.stamp.clone())
    }
}

/// Read the live record at `at`, or `None` when no record is there.
pub(in crate::log_sync) async fn live(
    store: &FoldDB,
    namespace: &str,
    record_key: &str,
    at: &KeyValue,
    owner: &NodeKey,
) -> Result<Option<Live>, String> {
    let Some((revision, creator)) =
        shared_record::read_revision_and_creator(store, namespace, record_key).await?
    else {
        return Ok(None);
    };
    let stamp = store
        .mutation_manager()
        .replay_winner_of(namespace, at)
        .await
        .map_err(|error| error.to_string())?;
    // A record no proposer created counts as the owner's.
    let creator = creator
        .as_deref()
        .and_then(|hex| NodeKey::from_hex(hex).ok())
        .unwrap_or(*owner);
    Ok(Some(Live {
        revision,
        stamp,
        creator,
    }))
}

fn base_of(expected: &Expect) -> ProposalBase<Option<ReplayStamp>> {
    match expected {
        Expect::Absent => ProposalBase::Absent,
        Expect::Stamp(stamp) => ProposalBase::Record(stamp.clone().map(Some)),
    }
}

fn allowed(role: Option<Role>, proposer: &NodeKey, expected: &Expect, live: Option<&Live>) -> bool {
    let winner = live.map(|live| (live.stamp.clone(), live.creator));
    proposal_may_write(role, proposer, base_of(expected), winner)
}

/// Whether the expected state names the live record. Creator is not part of this check:
/// a submit refusal that passes here and fails [`allowed`] is about who created the record.
fn state_matches(expected: &Expect, live: Option<&Live>) -> bool {
    match (expected, live) {
        (Expect::Absent, None) => true,
        (Expect::Stamp(Some(want)), Some(live)) => live.stamp.as_ref() == Some(want),
        _ => false,
    }
}

/// Whether the record rule lets `proposer` make this change, with the role its
/// grants gave it at `at_ms`.
pub(in crate::log_sync) fn may_write(
    book: &GrantBook,
    proposer: &NodeKey,
    at_ms: u64,
    expected: &Expect,
    live: Option<&Live>,
) -> bool {
    let role = book.state().role_at(proposer, at_ms);
    allowed(role, proposer, expected, live)
}

/// Why the record rule refuses a proposal.
pub(super) enum Refusal {
    /// The proposer holds no role that may propose.
    Role,
    /// The proposer holds `submit`, and another node created the record.
    NotCreator,
    /// The record is not in the state the proposal expects.
    ExpectedState,
}

/// [`may_write`], with the reason of a refusal. Write no longer proposes, so a
/// submit refusal that matches the live state but not the creator is NotCreator;
/// any other mismatch is ExpectedState.
pub(super) fn check(
    book: &GrantBook,
    proposer: &NodeKey,
    at_ms: u64,
    expected: &Expect,
    live: Option<&Live>,
) -> Result<(), Refusal> {
    let role = book.state().role_at(proposer, at_ms);
    if !may_propose(role) {
        Err(Refusal::Role)
    } else if allowed(role, proposer, expected, live) {
        Ok(())
    } else if state_matches(expected, live) && live.is_some_and(|live| live.creator != *proposer) {
        Err(Refusal::NotCreator)
    } else {
        Err(Refusal::ExpectedState)
    }
}

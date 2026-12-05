//! Self-contained snapshots, monotone rare selection, and exact owner retirement dispositions.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::storage::{AllocationId, AllocationPurpose, AllocationSpec, R2ObjectKind, R2ObjectRef};
use crate::{
    ContractError, FileIdentity, Hex32, Lane, NodeKey, Position, Scope, Signed, StatementBody,
    MAX_SEEN_HASHES, U64,
};

/// Immutable qualified snapshot generation; its namespace is never shared with another attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotAttempt {
    /// Owner-authorized transport scope.
    pub scope: Scope,
    /// Monotone selector-issued generation.
    pub generation: U64,
    /// Stable owner request identity.
    pub request_id: Hex32,
    /// Permanent relative prefix, ending in slash, unique to this generation.
    pub namespace: String,
    /// One bounded maintenance allocation, not ordinary user backlog capacity.
    pub allocation: AllocationId,
}

impl SnapshotAttempt {
    /// Check attempt/namespace/allocation framing; provider namespace binding is also required.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.allocation.check()?;
        if self.generation.get() == 0
            || self.allocation.scope != self.scope
            || self.request_id == Hex32::ZERO
            || !self.namespace.ends_with('/')
            || self.namespace.len() > 1024
        {
            return Err(ContractError::Invalid("snapshot.attempt"));
        }
        crate::storage::check_key(self.namespace.trim_end_matches('/'))?;
        let scope = self.scope;
        let expected = format!(
            "objects/{}/{}/{}/{}/attempts/{}/",
            scope.account_id,
            scope.account_epoch,
            scope.database_id,
            scope.epoch,
            self.allocation.generation
        );
        if self.namespace != expected {
            return Err(ContractError::Invalid("snapshot.namespace"));
        }
        Ok(())
    }

    /// Verify the separate account reservation before selecting or installing this attempt.
    pub fn check_allocation(&self, allocation: &AllocationSpec) -> Result<(), ContractError> {
        self.check()?;
        allocation.check()?;
        if allocation.id != self.allocation
            || allocation.purpose
                != (AllocationPurpose::Snapshot {
                    snapshot_generation: self.generation,
                })
        {
            return Err(ContractError::Invalid("snapshot.allocation"));
        }
        Ok(())
    }
}

/// Owner checkpoint rooted in a published-only isolated view, never a raw live home.
/// Each inventory is immutable, fully paginated and counted; finite pages replace old ancestry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotManifest {
    /// Exact reserved generation and maintenance allocation.
    pub attempt: SnapshotAttempt,
    /// Database publisher; readers must verify its database ownership independently.
    pub publisher: NodeKey,
    /// Native home format required to open the restored store packs.
    pub home_format: u32,
    /// R2 root of the finite native-pack inventory; file blobs are excluded.
    pub store_inventory: R2ObjectRef,
    /// Exact number of native packs, not a truncated listing count.
    pub store_pack_count: U64,
    /// R2 root of the exact B2-receipt/reference inventory.
    pub b2_inventory: R2ObjectRef,
    /// Exact required B2 physical-reference count.
    pub b2_count: U64,
    /// Self-contained grant/publication/dependency checkpoint material.
    pub anchors: R2ObjectRef,
    /// Owner-only sealed moderation-state root; ordinary readers never receive its plaintext.
    pub owner_state: Option<R2ObjectRef>,
    /// Independent source positions for confirmed published history.
    pub published: Vec<Position>,
    /// Independent pending-proposal positions and unresolved retained state.
    pub pending: Vec<Position>,
}

impl StatementBody for SnapshotManifest {
    const DOMAIN: &'static str = "lastdb-r2-gossip-snapshot-manifest-v1";
    fn check(&self) -> Result<(), ContractError> {
        self.attempt.check()?;
        if self.publisher == Hex32::ZERO
            || self.home_format == 0
            || self.store_pack_count.get() == 0
        {
            return Err(ContractError::Invalid("snapshot.identity"));
        }
        if self.store_inventory.kind != R2ObjectKind::CheckpointAnchor
            || self.b2_inventory.kind != R2ObjectKind::CheckpointAnchor
        {
            return Err(ContractError::Invalid("snapshot.inventory_kind"));
        }
        for object in [&self.store_inventory, &self.b2_inventory, &self.anchors]
            .into_iter()
            .chain(self.owner_state.iter())
        {
            object.check()?;
            if object.scope != self.attempt.scope
                || !object.key.starts_with(&self.attempt.namespace)
                || !matches!(
                    object.kind,
                    R2ObjectKind::SnapshotManifest | R2ObjectKind::CheckpointAnchor
                )
            {
                return Err(ContractError::Invalid("snapshot.namespace"));
            }
        }
        check_positions(&self.published, self.attempt.scope, Lane::Published)?;
        check_positions(&self.pending, self.attempt.scope, Lane::Pending)
    }
}

/// Selected immutable manifest and its permanent R2 object; replacing it retires its namespace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectedSnapshot {
    /// Exact owner-signed checkpoint.
    pub manifest: Signed<SnapshotManifest>,
    /// Permanent serialized signed manifest bytes, not a temporary download URL.
    pub object: R2ObjectRef,
}

impl SelectedSnapshot {
    /// Validate statement framing and the generation-specific locator.
    pub fn check(&self) -> Result<(), ContractError> {
        self.manifest.digest()?;
        self.object.check()?;
        let bytes = self.manifest.canonical_bytes()?;
        let attempt = &self.manifest.body.attempt;
        if self.object.scope != attempt.scope
            || self.object.sha256 != Hex32::from_bytes(Sha256::digest(&bytes).into())
            || self.object.bytes.get() != bytes.len() as u64
            || self.object.kind != R2ObjectKind::SnapshotManifest
            || !self.object.key.starts_with(&attempt.namespace)
        {
            return Err(ContractError::Invalid("snapshot.selected"));
        }
        Ok(())
    }
}

/// Sole CAS authority for reserve/install/cancel; all other issued generations are retired.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotSelector {
    /// Database and transport generation.
    pub scope: Scope,
    /// Monotone record revision, compared alongside its provider ETag.
    pub revision: U64,
    /// Next never-used attempt generation.
    pub next_generation: U64,
    /// Complete installed recovery base, if bootstrap has finished.
    pub selected: Option<SelectedSnapshot>,
    /// At most one reserved replacement, never concurrently garbage-collected.
    pub candidate: Option<SnapshotAttempt>,
}

impl SnapshotSelector {
    /// Check live generation identities without retaining an unbounded retirement list.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        if self.next_generation.get() == 0 {
            return Err(ContractError::Invalid("snapshot.next_generation"));
        }
        if let Some(selected) = &self.selected {
            selected.check()?;
            let attempt = &selected.manifest.body.attempt;
            if attempt.scope != self.scope || attempt.generation >= self.next_generation {
                return Err(ContractError::Invalid("snapshot.selected_generation"));
            }
        }
        if let Some(candidate) = &self.candidate {
            candidate.check()?;
            if candidate.scope != self.scope
                || candidate.generation >= self.next_generation
                || self.selected.as_ref().is_some_and(|selected| {
                    selected.manifest.body.attempt.generation == candidate.generation
                })
            {
                return Err(ContractError::Invalid("snapshot.candidate_generation"));
            }
        }
        Ok(())
    }

    /// A stale cancelled/replaced generation cannot become active through another key.
    #[must_use]
    pub fn is_retired(&self, generation: U64) -> bool {
        generation.get() > 0
            && generation < self.next_generation
            && self
                .selected
                .as_ref()
                .is_none_or(|selected| selected.manifest.body.attempt.generation != generation)
            && self
                .candidate
                .as_ref()
                .is_none_or(|candidate| candidate.generation != generation)
    }

    /// Shape predicate after owner signatures, complete inventory and causal closure checks.
    pub fn allows(&self, next: &Self) -> Result<bool, ContractError> {
        self.check()?;
        next.check()?;
        if self == next {
            return Ok(true);
        }
        if self.scope != next.scope
            || self.revision.get().checked_add(1) != Some(next.revision.get())
        {
            return Ok(false);
        }
        if self.candidate.is_none() && next.selected == self.selected {
            return Ok(next
                .candidate
                .as_ref()
                .is_some_and(|candidate| candidate.generation == self.next_generation)
                && self.next_generation.get().checked_add(1) == Some(next.next_generation.get()));
        }
        let Some(candidate) = &self.candidate else {
            return Ok(false);
        };
        if next.candidate.is_some() || next.next_generation != self.next_generation {
            return Ok(false);
        }
        if next.selected == self.selected {
            return Ok(true);
        }
        let Some(selected) = &next.selected else {
            return Ok(false);
        };
        if &selected.manifest.body.attempt != candidate {
            return Ok(false);
        }
        Ok(self.selected.as_ref().is_none_or(|old| {
            old.manifest.body.publisher == selected.manifest.body.publisher
                && dominates(
                    &selected.manifest.body.published,
                    &old.manifest.body.published,
                )
                && dominates(&selected.manifest.body.pending, &old.manifest.body.pending)
        }))
    }
}

/// Owner's exact membership/retirement decision; sequence <= cut alone never substitutes for it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRetirement {
    /// Original exact file that belonged to the retained canonical history.
    pub file: FileIdentity,
    /// Its configured authorization scope.
    pub scope: Scope,
    /// Exact full signed publication-statement digest.
    pub publication_digest: Hex32,
    /// Exact immutable log object to retire.
    pub log_object: R2ObjectRef,
    /// Exact corresponding committed-manifest object to retire.
    pub commit_object: R2ObjectRef,
    /// Immutable owner checkpoint replacing this precise file.
    pub replacement_manifest_digest: Hex32,
    /// Selected snapshot generation, never a sequence-only coverage assertion.
    pub replacement_generation: U64,
    /// Owner-verified canonical membership proof/retirement commitment.
    pub membership_digest: Hex32,
}

impl StatementBody for FileRetirement {
    const DOMAIN: &'static str = "lastdb-r2-gossip-file-retirement-v1";
    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.file.check()?;
        self.log_object.check()?;
        self.commit_object.check()?;
        if self.file.stream.database_id != self.scope.database_id
            || self.log_object.scope != self.scope
            || self.commit_object.scope != self.scope
            || self.log_object.kind != R2ObjectKind::LogFile
            || self.commit_object.kind != R2ObjectKind::CommitManifest
            || self.log_object.sha256 != self.file.sha256
            || self.log_object.bytes != self.file.bytes
            || self.replacement_generation.get() == 0
            || self.membership_digest == Hex32::ZERO
            || self.publication_digest == Hex32::ZERO
            || self.replacement_manifest_digest == Hex32::ZERO
        {
            return Err(ContractError::Invalid("retirement.file"));
        }
        Ok(())
    }
}

fn check_positions(positions: &[Position], scope: Scope, lane: Lane) -> Result<(), ContractError> {
    if positions.len() > MAX_SEEN_HASHES {
        return Err(ContractError::Invalid("snapshot.positions"));
    }
    for position in positions {
        position.check()?;
        if position.stream.database_id != scope.database_id || position.stream.lane != lane {
            return Err(ContractError::Invalid("snapshot.position_scope"));
        }
    }
    if positions
        .windows(2)
        .any(|pair| pair[0].stream >= pair[1].stream)
    {
        return Err(ContractError::Invalid("snapshot.position_order"));
    }
    Ok(())
}

/// Necessary metadata comparison; actual chain ancestry and causal closure remain mandatory.
fn dominates(next: &[Position], previous: &[Position]) -> bool {
    previous.iter().all(|old| {
        next.iter().any(|new| {
            new.stream == old.stream
                && (new.seq > old.seq || (new.seq == old.seq && new.hash == old.hash))
        })
    })
}

//! Explicit resumable local compaction status and checkpoint model.

mod worker;

use crate::platform::unpoison;
use crate::storage::disk_pack::{map, physical};
use crate::storage::error::{StorageError, StorageResult};
use laststore::disk_run::home::CheckpointSpec;
use serde::{Deserialize, Serialize};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard};
use uuid::Uuid;
use NativeCleanupPhase::*;

const NODE_CLEANUP_CHECKPOINT: CheckpointSpec = CheckpointSpec {
    file_name: disk_format::binary::NODE_CLEANUP_FILE,
    magic: disk_format::binary::NODE_CLEANUP_MAGIC,
    max_bytes: disk_format::binary::NODE_CLEANUP_MAX_BYTES,
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeCleanupPhase {
    #[default]
    Idle,
    Pending,
    Running,
    WaitingForReads,
    Retrying,
    RecoveryRequired,
    Complete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeCleanupBoundary {
    pub main_frontier: u64,
    pub cas_frontier: u64,
    pub main_generation: u64,
    pub cas_generation: u64,
}

impl NativeCleanupBoundary {
    fn capture(v2: &physical::V2Home) -> Self {
        let (main, cas) = (v2.home.current_root(), v2.cas.current_root());
        Self {
            main_frontier: main.frontier(),
            cas_frontier: cas.frontier(),
            main_generation: main.generation(),
            cas_generation: cas.generation(),
        }
    }

    fn covers(self, earlier: Self) -> bool {
        self.main_frontier >= earlier.main_frontier
            && self.cas_frontier >= earlier.cas_frontier
            && self.main_generation >= earlier.main_generation
            && self.cas_generation >= earlier.cas_generation
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeCleanupHome {
    #[serde(skip)]
    pub(super) has_unsealed_commits: bool,
    pub tiered_runs: usize,
    pub merging_runs: usize,
    pub held_retired_bytes: u64,
    pub removed_files: u64,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeCleanupStatus {
    pub version: u32,
    pub request_id: Option<String>,
    pub phase: NativeCleanupPhase,
    pub complete: bool,
    pub scope: String,
    pub main_home: String,
    pub cas_home: String,
    pub requested_at: Option<u64>,
    pub target: Option<NativeCleanupBoundary>,
    pub completed_at: Option<u64>,
    pub completed_through: Option<NativeCleanupBoundary>,
    pub merge_steps_since_resume: u64,
    pub main: NativeCleanupHome,
    pub cas: NativeCleanupHome,
    pub last_error: Option<String>,
    pub backup_copies_excluded: bool,
    pub live_cas_orphan_repair_included: bool,
}

impl NativeCleanupStatus {
    fn idle(v2: &physical::V2Home) -> Self {
        Self {
            version: disk_format::versions::NODE_CLEANUP_VERSION,
            scope: "already_deleted_records_in_active_main_and_cas_stores".into(),
            main_home: v2.home.identity().to_string(),
            cas_home: v2.cas.identity().to_string(),
            backup_copies_excluded: true,
            ..Self::default()
        }
    }

    fn needs_merge(&self) -> bool {
        self.main.has_unsealed_commits
            || self.cas.has_unsealed_commits
            || (self.main.tiered_runs
                | self.main.merging_runs
                | self.cas.tiered_runs
                | self.cas.merging_runs)
                != 0
    }

    fn active(&self) -> bool {
        self.request_id.is_some() && !matches!(self.phase, Complete | RecoveryRequired)
    }

    pub(super) fn to_disk(&self) -> disk_format::dto_ops::NodeCleanupFile {
        use disk_format::dto_ops::{
            NodeCleanupBoundaryFile, NodeCleanupFile, NodeCleanupHomeFile, NodeCleanupPhaseFile,
        };
        let map_phase = |phase: NativeCleanupPhase| match phase {
            Idle => NodeCleanupPhaseFile::Idle,
            Pending => NodeCleanupPhaseFile::Pending,
            Running => NodeCleanupPhaseFile::Running,
            WaitingForReads => NodeCleanupPhaseFile::WaitingForReads,
            Retrying => NodeCleanupPhaseFile::Retrying,
            RecoveryRequired => NodeCleanupPhaseFile::RecoveryRequired,
            Complete => NodeCleanupPhaseFile::Complete,
        };
        let map_boundary = |b: NativeCleanupBoundary| NodeCleanupBoundaryFile {
            main_frontier: b.main_frontier,
            cas_frontier: b.cas_frontier,
            main_generation: b.main_generation,
            cas_generation: b.cas_generation,
        };
        let map_home = |h: &NativeCleanupHome| NodeCleanupHomeFile {
            tiered_runs: h.tiered_runs,
            merging_runs: h.merging_runs,
            held_retired_bytes: h.held_retired_bytes,
            removed_files: h.removed_files,
        };
        NodeCleanupFile {
            version: self.version,
            request_id: self.request_id.clone(),
            phase: map_phase(self.phase),
            complete: self.complete,
            scope: self.scope.clone(),
            main_home: self.main_home.clone(),
            cas_home: self.cas_home.clone(),
            requested_at: self.requested_at,
            target: self.target.map(map_boundary),
            completed_at: self.completed_at,
            completed_through: self.completed_through.map(map_boundary),
            merge_steps_since_resume: self.merge_steps_since_resume,
            main: map_home(&self.main),
            cas: map_home(&self.cas),
            last_error: self.last_error.clone(),
            backup_copies_excluded: self.backup_copies_excluded,
            live_cas_orphan_repair_included: self.live_cas_orphan_repair_included,
        }
    }

    fn from_disk(file: disk_format::dto_ops::NodeCleanupFile) -> Self {
        use disk_format::dto_ops::{
            NodeCleanupBoundaryFile, NodeCleanupHomeFile, NodeCleanupPhaseFile,
        };
        let map_phase = |phase: NodeCleanupPhaseFile| match phase {
            NodeCleanupPhaseFile::Idle => Idle,
            NodeCleanupPhaseFile::Pending => Pending,
            NodeCleanupPhaseFile::Running => Running,
            NodeCleanupPhaseFile::WaitingForReads => WaitingForReads,
            NodeCleanupPhaseFile::Retrying => Retrying,
            NodeCleanupPhaseFile::RecoveryRequired => RecoveryRequired,
            NodeCleanupPhaseFile::Complete => Complete,
        };
        let map_boundary = |b: NodeCleanupBoundaryFile| NativeCleanupBoundary {
            main_frontier: b.main_frontier,
            cas_frontier: b.cas_frontier,
            main_generation: b.main_generation,
            cas_generation: b.cas_generation,
        };
        let map_home = |h: NodeCleanupHomeFile| NativeCleanupHome {
            has_unsealed_commits: false,
            tiered_runs: h.tiered_runs,
            merging_runs: h.merging_runs,
            held_retired_bytes: h.held_retired_bytes,
            removed_files: h.removed_files,
        };
        Self {
            version: file.version,
            request_id: file.request_id,
            phase: map_phase(file.phase),
            complete: file.complete,
            scope: file.scope,
            main_home: file.main_home,
            cas_home: file.cas_home,
            requested_at: file.requested_at,
            target: file.target.map(map_boundary),
            completed_at: file.completed_at,
            completed_through: file.completed_through.map(map_boundary),
            merge_steps_since_resume: file.merge_steps_since_resume,
            main: map_home(file.main),
            cas: map_home(file.cas),
            last_error: file.last_error,
            backup_copies_excluded: file.backup_copies_excluded,
            live_cas_orphan_repair_included: file.live_cas_orphan_repair_included,
        }
    }
}

pub(in crate::storage) struct CleanupJob {
    owner_lock: Arc<tokio::sync::Mutex<()>>,
    running: AtomicBool,
    status: Mutex<NativeCleanupStatus>,
}

impl CleanupJob {
    pub(in crate::storage) fn open(v2: &physical::V2Home) -> Self {
        let status = load(v2).unwrap_or_else(|error| NativeCleanupStatus {
            phase: RecoveryRequired,
            last_error: Some(truncate_error(&error)),
            ..NativeCleanupStatus::idle(v2)
        });
        Self {
            owner_lock: Arc::default(),
            running: AtomicBool::new(false),
            status: Mutex::new(status),
        }
    }

    fn lock_status(&self) -> MutexGuard<'_, NativeCleanupStatus> {
        unpoison(&self.status)
    }

    fn get(&self) -> NativeCleanupStatus {
        self.lock_status().clone()
    }

    fn set(&self, status: NativeCleanupStatus) {
        *self.lock_status() = status;
    }
}

fn truncate_error(error: &impl std::fmt::Display) -> String {
    error.to_string().chars().take(1024).collect()
}

fn load(v2: &physical::V2Home) -> StorageResult<NativeCleanupStatus> {
    let idle = NativeCleanupStatus::idle(v2);
    let Some(bytes) = v2
        .home
        .load_checkpoint(NODE_CLEANUP_CHECKPOINT)
        .map_err(map)?
    else {
        return Ok(idle);
    };
    let file: disk_format::dto_ops::NodeCleanupFile = serde_json::from_slice(&bytes)
        .map_err(|_| StorageError::invalid("native cleanup checkpoint encoding is invalid"))?;
    let status = NativeCleanupStatus::from_disk(file);
    let current = NativeCleanupBoundary::capture(v2);
    let done_ok = if status.complete {
        matches!(
            (status.completed_at, status.completed_through, status.target),
            (Some(_), Some(finished), Some(target)) if finished.covers(target) && current.covers(finished)
        )
    } else {
        (status.completed_at, status.completed_through) == (None, None)
    };
    let same_id = (
        status.version,
        &status.scope,
        &status.main_home,
        &status.cas_home,
    ) == (idle.version, &idle.scope, &idle.main_home, &idle.cas_home);
    let request_ok = status
        .request_id
        .as_deref()
        .is_some_and(|id| Uuid::parse_str(id).is_ok());
    let flags_ok =
        same_id && status.backup_copies_excluded && !status.live_cas_orphan_repair_included;
    let phase_ok = status.complete == (status.phase == Complete)
        && status.phase != Idle
        && status.requested_at.is_some();
    let valid = flags_ok
        && done_ok
        && request_ok
        && phase_ok
        && status.target.is_some_and(|target| current.covers(target));
    valid
        .then_some(status)
        .ok_or_else(|| StorageError::invalid("invalid cleanup checkpoint"))
}

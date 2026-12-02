//! Pending batch staging, accepted-note slot, and memory accounting for native write scopes.

use super::*;
use crate::storage::disk_backup::accepted::Note;
use crate::storage::local_file_ref::SidecarPlan;
use lastdb_model::storage_policy::native_write::PENDING_MEMORY_BYTES;
use laststore::disk_run::{MAX_RUN_KEY_BYTES, MAX_RUN_VALUE_BYTES};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::{future::Future, pin::Pin, sync::MutexGuard};

mod scope;

pub(crate) use super::record_warm;
pub use scope::PackReadScope;
pub(crate) use scope::{after_commit, blocked, phases, publication, scope, traits};

type Coord = (String, String);
type AfterCommit = Pin<Box<dyn Future<Output = StorageResult<()>> + Send>>;

#[derive(Default)]
struct PendingMutations {
    ops: Vec<Arc<HomeMutation>>,
    index: BTreeMap<Coord, usize>,
    pending_bytes: u64,
    max_body_bytes: usize,
}

pub(in crate::storage) struct PendingBatch {
    home_id: uuid::Uuid,
    after_commit: Mutex<Vec<AfterCommit>>,
    mutation_limit: Mutex<Option<String>>,
    mutations: Mutex<PendingMutations>,
    pub(in crate::storage::disk_pack) publications: publication::PendingPublications,
    accepted: Mutex<Vec<Note>>,
    local_file_refs: Mutex<SidecarPlan>,
    frozen: AtomicBool,
    pub(in crate::storage::disk_pack) operation_limit: usize,
    pub(in crate::storage::disk_pack) warm_records: Mutex<record_warm::StagedWarmRecords>,
    /// When the queue turn that commits this batch reached each step.
    pub(in crate::storage::disk_pack) clock: phases::TurnClock,
}

tokio::task_local! { static WRITE: Arc<PendingBatch>; }

impl PendingBatch {
    fn new(rt: &PackRuntime) -> Self {
        Self {
            home_id: rt.physical.home.identity(),
            after_commit: Mutex::default(),
            mutation_limit: Mutex::default(),
            mutations: Mutex::default(),
            publications: publication::PendingPublications::default(),
            accepted: Mutex::default(),
            local_file_refs: Mutex::default(),
            frozen: AtomicBool::new(false),
            operation_limit: rt.batch_operation_limit(),
            warm_records: Mutex::default(),
            clock: phases::TurnClock::default(),
        }
    }

    fn lock_mutations(&self) -> MutexGuard<'_, PendingMutations> {
        self.mutations.lock().expect("native pending batch")
    }

    fn lock_after_commit(&self) -> MutexGuard<'_, Vec<AfterCommit>> {
        self.after_commit.lock().expect("native post-commit work")
    }

    pub(in crate::storage) fn current(rt: &PackRuntime) -> Option<Arc<Self>> {
        WRITE
            .try_with(Arc::clone)
            .ok()
            .filter(|batch| batch.home_id == rt.physical.home.identity())
    }

    pub(in crate::storage) fn stage_accepted_notes(&self, notes: Vec<Note>) -> StorageResult<()> {
        if self.frozen.load(Ordering::Acquire) {
            return Err(StorageError::InvalidOperation(
                "accepted notes require an open write batch".into(),
            ));
        }
        let mut accepted = self.accepted.lock().expect("accepted notes");
        let max_notes = crate::storage::disk_backup::accepted::NOTES_MAX;
        if accepted.len().saturating_add(notes.len()) > max_notes {
            let detail =
                format!("a write that is captured for upload holds at most {max_notes} mutations");
            return Err(self.remember_limit(StorageError::mutation_limit(detail)));
        }
        let mut seen: BTreeSet<&str> = accepted.iter().map(|n| n.mutation_id.as_str()).collect();
        let mut note_bytes = 0u64;
        let msg = "complete native mutation exceeds pending memory allowance";
        for note in &notes {
            if !seen.insert(note.mutation_id.as_str()) {
                return Err(StorageError::InvalidOperation(
                    "mutation id was already accepted into the spool".into(),
                ));
            }
            note_bytes = note_bytes
                .checked_add(note.byte_weight())
                .ok_or_else(|| self.remember_limit(StorageError::mutation_limit(msg)))?;
        }
        let mut data = self.lock_mutations();
        let cap = PENDING_MEMORY_BYTES - 256;
        data.pending_bytes = data
            .pending_bytes
            .checked_add(note_bytes)
            .filter(|&b| b <= cap)
            .ok_or_else(|| self.remember_limit(StorageError::mutation_limit(msg)))?;
        drop(data);
        accepted.extend(notes);
        Ok(())
    }

    pub(in crate::storage::disk_pack) fn accepted_len(&self) -> usize {
        self.accepted.lock().expect("accepted notes").len()
    }

    pub(in crate::storage::disk_pack) fn accepted_notes(&self) -> MutexGuard<'_, Vec<Note>> {
        self.accepted.lock().expect("accepted notes")
    }

    pub(in crate::storage) fn has_accepted_notes(&self) -> bool {
        !self.accepted.lock().expect("accepted notes").is_empty()
    }

    pub(in crate::storage) fn take_accepted_notes(&self) -> Vec<Note> {
        std::mem::take(&mut *self.accepted.lock().expect("accepted notes"))
    }

    pub(in crate::storage) fn stage_local_file_refs(&self, plan: SidecarPlan) -> StorageResult<()> {
        if self.frozen.load(Ordering::Acquire) {
            return Err(StorageError::InvalidOperation(
                "local file references require an open write batch".into(),
            ));
        }
        let mut refs = self.local_file_refs.lock().expect("local file refs");
        refs.removals.extend(plan.removals);
        refs.additions.extend(plan.additions);
        Ok(())
    }

    pub(in crate::storage) fn has_local_file_refs(&self) -> bool {
        !self
            .local_file_refs
            .lock()
            .expect("local file refs")
            .is_empty()
    }

    pub(in crate::storage) fn take_local_file_refs(&self) -> SidecarPlan {
        std::mem::take(&mut *self.local_file_refs.lock().expect("local file refs"))
    }

    fn is_empty(&self) -> StorageResult<bool> {
        let empty = self.lock_mutations().ops.is_empty()
            && self.lock_after_commit().is_empty()
            && !self.has_accepted_notes()
            && !self.has_local_file_refs();
        Ok(empty && self.publications.is_empty()?)
    }

    pub(in crate::storage::disk_pack) fn lookup(
        &self,
        col: &str,
        key: &str,
    ) -> Option<Arc<HomeMutation>> {
        let data = self.lock_mutations();
        data.index
            .get(&(col.into(), key.into()))
            .map(|&at| Arc::clone(&data.ops[at]))
    }

    pub(in crate::storage::disk_pack) fn matching(
        &self,
        col: &str,
        start: &[u8],
        end: &[u8],
    ) -> Vec<Arc<HomeMutation>> {
        let data = self.lock_mutations();
        data.index
            .iter()
            .filter(|((ns, key), _)| ns == col && key.as_bytes() >= start && key.as_bytes() < end)
            .map(|(_, &at)| Arc::clone(&data.ops[at]))
            .collect()
    }

    fn remember_limit(&self, error: StorageError) -> StorageError {
        if let StorageError::MutationLimit { detail } = &error {
            self.mutation_limit
                .lock()
                .expect("native complete mutation limit")
                .get_or_insert_with(|| detail.clone());
        }
        error
    }

    pub(in crate::storage::disk_pack) fn stage(&self, ops: Vec<HomeMutation>) -> StorageResult<()> {
        if self.frozen.load(Ordering::Acquire) {
            return Err(StorageError::invalid("native accepted batch is immutable"));
        }
        batch_bytes(&ops, self.operation_limit).map_err(|e| self.remember_limit(e))?;
        let mut data = self.lock_mutations();
        let (cur, inc, lim) = (data.ops.len(), ops.len(), self.operation_limit);
        if cur.checked_add(inc).is_none_or(|c| c > lim) {
            let mut uniq: BTreeSet<_> = data
                .index
                .keys()
                .map(|(c, k)| (c.as_str(), k.as_str()))
                .collect();
            uniq.extend(
                ops.iter()
                    .map(|op| (op.collection.as_str(), op.key.as_str())),
            );
            let proj = cur.saturating_add(inc);
            let detail = format!(
                "complete native mutation exceeds {lim} storage operations: current={cur}, incoming={inc}, projected={proj}, projected_unique={}",
                uniq.len()
            );
            return Err(self.remember_limit(StorageError::mutation_limit(detail)));
        }
        let msg = "complete native mutation exceeds pending memory allowance";
        let (pending_bytes, max_body_bytes) = account_ops(
            &ops,
            data.pending_bytes,
            data.max_body_bytes,
            PENDING_MEMORY_BYTES - 256,
            msg,
        )
        .map_err(|e| self.remember_limit(e))?;
        data.ops
            .try_reserve(ops.len())
            .map_err(|_| StorageError::backend("mutation alloc refused"))?;
        for op in ops {
            let at = data.ops.len();
            data.index
                .insert((op.collection.clone(), op.key.clone()), at);
            data.ops.push(Arc::new(op));
        }
        data.pending_bytes = pending_bytes;
        data.max_body_bytes = max_body_bytes;
        Ok(())
    }

    pub(in crate::storage::disk_pack) fn changed_coordinates(&self) -> Vec<Coord> {
        self.lock_mutations().index.keys().cloned().collect()
    }

    pub(in crate::storage::disk_pack) async fn deliver(&self) -> StorageResult<()> {
        let mut actions: VecDeque<_> = std::mem::take(&mut *self.lock_after_commit()).into();
        while let Some(action) = actions.pop_front() {
            if let Err(error) = action.await {
                self.lock_after_commit().extend(actions);
                return Err(error);
            }
        }
        Ok(())
    }
}

pub(in crate::storage) fn stage_accepted(
    runtime: &PackRuntime,
    notes: Vec<Note>,
) -> StorageResult<()> {
    if notes.is_empty() {
        return Ok(());
    }
    let batch = PendingBatch::current(runtime).ok_or_else(|| {
        StorageError::InvalidOperation("accepted notes require an open write batch".into())
    })?;
    batch.stage_accepted_notes(notes)
}

pub(in crate::storage) fn take_accepted_notes(requests: &[Arc<PendingBatch>]) -> Vec<Note> {
    let mut notes = Vec::new();
    for request in requests {
        notes.extend(request.take_accepted_notes());
    }
    notes
}

/// Note on every batch of a queue turn that the turn reached `mark`.
pub(in crate::storage::disk_pack) fn mark_turn(requests: &[Arc<PendingBatch>], mark: phases::Mark) {
    for request in requests {
        request.clock.mark(mark);
    }
}

pub(in crate::storage) fn has_accepted(requests: &[Arc<PendingBatch>]) -> bool {
    requests.iter().any(|request| request.has_accepted_notes())
}

pub(in crate::storage) fn stage_local_file_refs(
    runtime: &PackRuntime,
    plan: SidecarPlan,
) -> StorageResult<()> {
    if plan.is_empty() {
        return Ok(());
    }
    let batch = PendingBatch::current(runtime).ok_or_else(|| {
        StorageError::InvalidOperation("local file references require an open write batch".into())
    })?;
    batch.stage_local_file_refs(plan)
}

pub(in crate::storage) fn take_local_file_refs(requests: &[Arc<PendingBatch>]) -> SidecarPlan {
    let mut plan = SidecarPlan::default();
    for request in requests {
        let next = request.take_local_file_refs();
        plan.removals.extend(next.removals);
        plan.additions.extend(next.additions);
    }
    plan
}

pub(in crate::storage) fn has_local_file_refs(requests: &[Arc<PendingBatch>]) -> bool {
    requests.iter().any(|request| request.has_local_file_refs())
}

fn account_ops(
    ops: &[HomeMutation],
    mut bytes: u64,
    mut max_body: usize,
    cap: u64,
    msg: &'static str,
) -> StorageResult<(u64, usize)> {
    for op in ops {
        let body = op.body.as_ref().map_or(0, Vec::len);
        if op.collection.is_empty()
            || op.collection.len() > 65531
            || 2 + op.collection.len() + op.key.len() > MAX_RUN_KEY_BYTES
            || body > MAX_RUN_VALUE_BYTES
        {
            return Err(StorageError::invalid(
                "collection, key, or value exceeds format bounds",
            ));
        }
        max_body = max_body.max(body);
        let add = (160 + op.collection.len() + 2 * op.key.len() + body) as u64;
        bytes = bytes
            .checked_add(add)
            .filter(|&b| b <= cap)
            .ok_or_else(|| StorageError::mutation_limit(msg))?;
    }
    Ok((bytes, max_body))
}

pub(in crate::storage::disk_pack) fn batch_bytes(
    ops: &[HomeMutation],
    limit: usize,
) -> StorageResult<u64> {
    if ops.len() > limit {
        return Err(StorageError::mutation_limit(format!(
            "complete native batch exceeds {limit} operations"
        )));
    }
    let msg = "batch exceeds pending memory allowance";
    account_ops(ops, 256, 0, PENDING_MEMORY_BYTES, msg).map(|(b, _)| b)
}

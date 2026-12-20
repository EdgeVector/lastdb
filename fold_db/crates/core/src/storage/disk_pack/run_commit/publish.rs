//! Durable commit preparation, two-home CAS split commits, and read-view installation.

use super::PreparedCommit;
use crate::storage::disk_pack::physical::{V2Home, V2Root, CAS_COLLECTION};
use crate::storage::disk_pack::transaction::phases::Mark;
use crate::storage::disk_pack::transaction::{self, batch_bytes, PendingBatch};
use crate::storage::disk_pack::{
    cas_delete, creation_refusal, map, record_warm, PackRuntime, StorageError, StorageResult,
};
use lastdb_model::storage_policy::native_write::PENDING_MEMORY_BYTES;
use laststore::disk_run::home::HomeMutation;
use laststore::space::reserve_space;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

type Coord = (String, String);

impl PackRuntime {
    pub(in crate::storage) fn commit(&self, ops: Vec<HomeMutation>) -> StorageResult<()> {
        if ops.is_empty() {
            return Ok(());
        }
        let prepared = self.prepare_commit(ops, 0, None)?;
        let changed: Vec<_> = prepared
            .mutations
            .iter()
            .map(|o| (o.collection.clone(), o.key.clone()))
            .collect();
        self.commit_prepared(prepared, &changed, &[])
    }

    pub(super) fn prepare_commit(
        &self,
        mutations: Vec<HomeMutation>,
        note_bytes: u64,
        prev: Option<&PreparedCommit>,
    ) -> StorageResult<PreparedCommit> {
        if self.fresh_initialization_pending() {
            return Err(creation_refusal(
                "creation holds durable proofs; source writes must wait",
            ));
        }
        if self.requires_recovery() {
            return Err(StorageError::backend(
                "writer requires reopen after failed publication",
            ));
        }
        let limit = self.batch_operation_limit();
        let incoming = batch_bytes(&mutations, limit)?
            .checked_add(note_bytes)
            .filter(|&b| b <= PENDING_MEMORY_BYTES)
            .ok_or_else(|| {
                StorageError::mutation_limit("batch exceeds pending memory allowance")
            })?;
        let pending_bytes = if let Some(prev) = prev {
            let ok = prev
                .mutations
                .len()
                .checked_add(mutations.len())
                .is_some_and(|n| n <= limit);
            let sum = prev
                .pending_bytes
                .checked_add(incoming)
                .and_then(|b| b.checked_sub(256));
            sum.filter(|&b| ok && b <= PENDING_MEMORY_BYTES)
                .ok_or_else(|| {
                    StorageError::write_limit("accepted prefix limit reached; retry after flush")
                })?
        } else {
            incoming
        };
        let cas_res = cas_delete::reserved_space(&mutations, prev.map(|p| p.mutations.as_slice()))?;
        let reserved = pending_bytes.saturating_add(cas_res);
        let space = match prev {
            Some(prev) => prev.space.reserve_extension(&self.space_policy, reserved),
            None => reserve_space(self.physical.home.path(), &self.space_policy, reserved),
        }
        .map_err(map)?;
        Ok(PreparedCommit {
            mutations,
            pending_bytes,
            space,
        })
    }

    pub(super) fn commit_prepared(
        &self,
        prepared: PreparedCommit,
        hidden: &[Coord],
        reqs: &[Arc<PendingBatch>],
    ) -> StorageResult<()> {
        let PreparedCommit {
            mut mutations,
            space,
            ..
        } = prepared;
        let (v2, before) = (&self.physical, self.physical.current_root().frontiers());
        let sidecar = transaction::take_local_file_refs(reqs);
        let notes = transaction::take_accepted_notes(reqs);
        // The spool records of the captured writes go into the main home in this same commit, so
        // a write and its entry become durable together.
        mutations.extend(self.prepare_accepted(before, &notes)?);
        transaction::mark_turn(reqs, Mark::SpoolRecords);
        let mut prune_refs = false;
        let result = (|| {
            cas_delete::require_clear(v2)?;
            if !sidecar.is_empty() {
                if mutations.iter().all(|op| op.collection == CAS_COLLECTION) {
                    return Err(StorageError::invalid(
                        "local file references require a main store commit",
                    ));
                }
                prune_refs =
                    crate::storage::local_file_ref::stage_for_commit(self, before.main, &sidecar)?;
            }
            commit_split(v2, mutations)?;
            transaction::mark_turn(reqs, Mark::LogFlush);
            self.publish_accepted()
        })();
        if let Err(error) = result {
            self.fail_accepted(before);
            self.failed.store(true, Ordering::Release);
            *self.failed_write.lock().expect("native failed write owner") = Some(space);
            return Err(error);
        }
        let next_root = v2.current_root();
        let next_main_frontier = next_root.main.frontier();
        self.install_committed(next_root, hidden, reqs)?;
        if prune_refs {
            crate::storage::local_file_ref::prune_if_empty(self, next_main_frontier);
        }
        drop(space);
        self.failed.store(false, Ordering::Release);
        self.spawn_merges();
        Ok(())
    }

    pub(super) fn install_committed(
        &self,
        cur: V2Root,
        hidden: &[Coord],
        reqs: &[Arc<PendingBatch>],
    ) -> StorageResult<()> {
        let records = record_warm::committed_records(reqs);
        let mut view = self.view.write().expect("native complete read view");
        if !hidden.is_empty() {
            view.revision = view
                .revision
                .checked_add(1)
                .ok_or_else(|| StorageError::backend("revision exhausted"))?;
        }
        if !hidden.is_empty() || !reqs.is_empty() || !records.is_empty() {
            let mut core = self.core.lock().expect("committed warm records");
            // The prefix already contains the coordinates in request order.
            core.invalidate_records(hidden);
            if !records.is_empty() {
                core.admit_records(records);
            }
        }
        // Releasing the final reference can unlink retired run files.
        let retired = std::mem::replace(&mut view.root, cur);
        drop(view);
        drop(retired);
        self.adopt_merged_root()
    }
}

fn commit_split(v2: &V2Home, ops: Vec<HomeMutation>) -> StorageResult<()> {
    let is_cas = |op: &HomeMutation| op.collection == CAS_COLLECTION;
    if !ops.iter().any(is_cas) {
        return v2.home.commit(ops).map_err(map);
    }
    let (cas, main): (Vec<_>, _) = ops.into_iter().partition(is_cas);
    let last: BTreeMap<_, _> = cas.into_iter().map(|op| (op.key.clone(), op)).collect();
    let (puts, deletes): (Vec<_>, _) = last.into_values().partition(|op| op.body.is_some());
    cas_delete::save(v2, !puts.is_empty(), !main.is_empty(), &deletes)?;
    if !puts.is_empty() {
        v2.cas.commit(puts).map_err(map)?;
    }
    if !main.is_empty() {
        v2.home.commit(main).map_err(map)?;
    }
    if !deletes.is_empty() {
        v2.cas.commit(deletes).map_err(map)?;
        v2.home
            .clear_checkpoint(cas_delete::CAS_DELETE_CHECKPOINT)
            .map_err(map)?;
    }
    Ok(())
}

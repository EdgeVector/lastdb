//! Changes of the spool that its own commit writes, and the start of a spool.

use super::super::{Error, Frontiers, OwnStream};
use super::types::{Meta, State, STATE_VERSION};
use super::upload::{checkpoint_new, checkpoint_position, UploadIdentity, UploadPosition};
use super::{files, inner::fresh, store, Change, Log, CLEAR_PART, CLEAR_PART_BYTES};
use crate::storage::disk_pack::physical::V2Home;
use crate::storage::error::StorageResult;
use laststore::disk_run::home::HomeMutation;

impl Log {
    pub(in crate::storage::disk_backup::accepted) fn mark_born(
        &self,
        frontiers: Frontiers,
    ) -> Result<(), Error> {
        let mut inner = self.lock()?;
        inner.refuse_gap()?;
        inner.history = false;
        let state = match inner.state.clone() {
            Some(_) if inner.head > 0 => return Ok(()),
            Some(state) => State {
                snapshot_required: false,
                opened_head: frontiers.total,
                ..state
            },
            None => fresh(frontiers.total, false),
        };
        inner.state = Some(state);
        inner.unsaved = true;
        Ok(())
    }

    /// A spool that has recorded no write starts at the head of its device's chain: the entries up
    /// to it were sent by the spool that held them before (an older build's, before an upgrade).
    /// The same rule holds for a new home, whose chain is empty. No old spool file is read.
    pub(in crate::storage) fn start_at_chain(
        &self,
        physical: &V2Home,
        chain_key: &str,
    ) -> Result<(), Error> {
        let mut inner = self.lock()?;
        let started = inner
            .state
            .as_ref()
            .is_some_and(|state| state.acked != 0 || state.upload.is_some());
        let awaits_initial = inner
            .state
            .as_ref()
            .is_some_and(|state| state.snapshot_required);
        if inner.blocked || inner.head != 0 || started || awaits_initial {
            return Ok(());
        }
        let opened = inner.state.as_ref().map_or_else(
            || physical.current_root().frontiers().total,
            |state| state.opened_head,
        );
        let Some(seq) = store::chain_seq(physical, chain_key)?.filter(|&seq| seq > 0) else {
            if inner.state.is_none()
                && inner.history
                && !crate::storage::disk_backup::prearm::has_ready(physical)
                && store::has_any_stream_head(physical)?
            {
                inner.state = Some(fresh(opened, false));
                inner.history = false;
                inner.unsaved = true;
            }
            return Ok(());
        };
        inner.state = Some(State {
            version: STATE_VERSION,
            opened_head: opened,
            acked: seq,
            snapshot_required: false,
            upload: None,
        });
        inner.head = seq;
        inner.history = false;
        inner.unsaved = true;
        Ok(())
    }

    /// The change that records that a snapshot covers the writes from before the stream.
    pub(in crate::storage::disk_backup::accepted) fn note_snapshot(
        &self,
        covered: u64,
    ) -> Result<Change, Error> {
        let inner = self.lock()?;
        inner.refuse_gap()?;
        let state = match inner.state.clone() {
            Some(state) if covered < state.opened_head => return Err(Error::Snapshot),
            Some(state) => State {
                snapshot_required: false,
                ..state
            },
            None => fresh(covered, false),
        };
        inner.change(state, Vec::new())
    }

    /// The change that records the files at `covered` as the first snapshot's cut. The caller
    /// holds the write gate, no entry exists yet, and the cut is already durable.
    pub(in crate::storage) fn pin_initial_frontier(&self, covered: u64) -> Result<Change, Error> {
        let inner = self.lock()?;
        inner.refuse_gap()?;
        let state = match &inner.state {
            Some(state) if inner.head == 0 && state.snapshot_required => State {
                opened_head: covered,
                ..state.clone()
            },
            None if inner.history => fresh(covered, true),
            _ => return Err(Error::Snapshot),
        };
        inner.change(state, Vec::new())
    }

    /// True when this home still owes its first snapshot and has never acknowledged or
    /// checkpointed any spool upload.
    pub(in crate::storage::disk_backup) fn is_unstarted_initial(&self) -> bool {
        self.lock().is_ok_and(|inner| match &inner.state {
            Some(state) => {
                state.version == STATE_VERSION
                    && state.snapshot_required
                    && state.acked == 0
                    && state.upload.is_none()
            }
            None => inner.history && !inner.blocked,
        })
    }

    /// Clear unsent local spool entries and the local device chain head before re-cutting the
    /// initial snapshot, preserving `snapshot_required = true` and `acked = 0`.
    pub(in crate::storage::disk_backup) fn clear_for_initial_snapshot(
        &self,
        physical: &V2Home,
        chain_key: Option<&str>,
    ) -> Result<Option<Change>, Error> {
        let inner = self.lock()?;
        let unstarted = match &inner.state {
            Some(state) => {
                state.version == STATE_VERSION
                    && state.snapshot_required
                    && state.acked == 0
                    && state.upload.is_none()
            }
            None => inner.history && !inner.blocked,
        };
        if !unstarted {
            return Err(Error::Snapshot);
        }
        // Delete the local device chain row in the first chunk so a crash after clearing
        // a full `CLEAR_PART` batch of spool entries never leaves a stale chain row behind.
        let mut ops = Vec::new();
        if let Some(key) = chain_key {
            if let Some(hides) = store::chain_bytes(physical, key)? {
                ops.push(
                    HomeMutation::new(crate::storage::format::METADATA_NAMESPACE, key, None)
                        .with_hides(hides),
                );
            }
        }
        ops.extend(store::clear_ops(physical)?);
        if ops.is_empty() && !inner.blocked && inner.head == 0 {
            return Ok(None);
        }
        let mut change = inner.change(fresh(physical.current_root().frontier(), true), ops)?;
        change.clears = true;
        Ok(Some(change))
    }

    /// The change that empties the spool of a restored home: the installed files carry the
    /// spool of the device that took the snapshot. With `own`, the spool then holds what this
    /// device's spool held before the restore: the position the relay confirmed and the
    /// unsent entries after it, with the bytes and the numbers they were signed with.
    pub(in crate::storage) fn reset(
        &self,
        physical: &V2Home,
        frontier: u64,
        own: Option<&OwnStream>,
    ) -> Result<Change, Error> {
        let inner = self.lock()?;
        let mut ops = store::clear_ops(physical)?;
        let mut state = fresh(frontier, false);
        let (mut through, mut added) = (0u64, 0u64);
        if let Some(own) = own {
            state.acked = own.sent;
            through = own.sent;
            let mut puts = Vec::with_capacity(own.unsent.len());
            for entry in &own.unsent {
                through = through.checked_add(1).ok_or(Error::Unavailable)?;
                if entry.sequence != through {
                    return Err(Error::Gap);
                }
                let extras = &entry.extra_files;
                let extra_bytes: u64 = extras.iter().map(|f| f.bytes).sum();
                let meta = Meta {
                    seq: through,
                    file_sha256: entry.file.as_ref().map(|file| file.sha256.clone()),
                    file_bytes: entry.file.as_ref().map_or(0, |file| file.bytes),
                    extra_bytes,
                };
                if let Some(file) = &entry.file {
                    files::copy(&self.files, through, &file.path, file.bytes)?;
                }
                for (index, extra) in extras.iter().enumerate() {
                    let index = u32::try_from(index).map_err(|_| Error::Unavailable)?;
                    files::copy_extra(&self.files, through, index, &extra.path, extra.bytes)?;
                }
                added = added.saturating_add(meta.weight(entry.signed.len()));
                puts.push(store::entry_op(&meta, &entry.signed)?);
            }
            if through != own.head.seq {
                return Err(Error::Gap);
            }
            // A key that is put again is not deleted first.
            ops.retain(|op| {
                !puts
                    .iter()
                    .any(|put| put.collection == op.collection && put.key == op.key)
            });
            ops.extend(puts);
        }
        let mut change = inner.change(state, ops)?;
        change.clears = true;
        change.through = through;
        change.added = added;
        Ok(change)
    }

    pub(in crate::storage::disk_backup::accepted) fn upload_position(
        &self,
        identity: &UploadIdentity,
    ) -> Result<Option<UploadPosition>, Error> {
        let inner = self.lock()?;
        inner.refuse_gap()?;
        let Some(checkpoint) = inner.state.as_ref().and_then(|state| state.upload.as_ref()) else {
            return Ok(None);
        };
        let position = super::upload::checkpoint_position(checkpoint, identity)?;
        let acked = inner.state.as_ref().map_or(0, |state| state.acked);
        if position.spool_through < acked {
            return Ok(None);
        }
        // The position and the acknowledgement are one write, so they cannot differ.
        if position.spool_through > acked {
            return Err(Error::Gap);
        }
        Ok(Some(position))
    }

    /// The change that confirms an upload through `position.spool_through` and drops those
    /// entries.
    pub(in crate::storage::disk_backup::accepted) fn plan_ack(
        &self,
        physical: &V2Home,
        identity: &UploadIdentity,
        after: u64,
        position: UploadPosition,
    ) -> Result<Change, Error> {
        let inner = self.lock()?;
        inner.refuse_gap()?;
        let view = inner.status();
        if after != view.acked || position.spool_through < after {
            return Err(Error::Behind);
        }
        if position.spool_through > view.head || position.seq == u64::MAX {
            return Err(Error::Ahead);
        }
        if view.snapshot_required && position.spool_through > after {
            return Err(Error::Snapshot);
        }
        let mut state = inner.state.clone().ok_or(Error::Gap)?;
        if let Some(previous) = &state.upload {
            let previous = checkpoint_position(previous, identity)?;
            if previous.spool_through > after || previous.seq > position.seq {
                return Err(Error::Conflict);
            }
        }
        let through = position.spool_through;
        let mut ops = Vec::new();
        let mut released = 0u64;
        let mut remove = Vec::new();
        for (meta, signed, encoded_bytes) in store::read_entries(physical, after + 1, through)? {
            released = released.saturating_add(meta.weight(signed.len()));
            if meta.file_sha256.is_some() || meta.extra_bytes > 0 {
                remove.push(files::path(&self.files, meta.seq));
                remove.extend(files::extra_paths(&self.files, meta.seq)?);
            }
            ops.push(store::delete_entry_op(meta.seq, encoded_bytes));
        }
        state.acked = through;
        state.upload = Some(checkpoint_new(identity, position));
        let mut change = inner.change(state, ops)?;
        change.released = released;
        change.remove = remove;
        Ok(change)
    }

    /// Write `change` with `commit`, under the write gate, then adopt it. Its state row carries
    /// every state change still in memory, so the commit writes no other.
    pub(in crate::storage) fn apply(
        &self,
        change: Change,
        mut commit: impl FnMut(Vec<HomeMutation>) -> StorageResult<()>,
    ) -> StorageResult<()> {
        let mut ops = change.ops;
        // A reset deletes every spool record, more than one commit may hold. Its deletes go
        // first, in parts, then the entries it puts back; the state row goes last. A crash
        // between parts leaves the old state row, and the restore runs the reset again.
        if change.clears {
            loop {
                let cut = part_end(&ops);
                if cut >= ops.len() {
                    break;
                }
                let rest = ops.split_off(cut);
                commit(std::mem::replace(&mut ops, rest))?;
            }
        }
        let unsaved = std::mem::replace(
            &mut self.lock().map_err(super::super::storage)?.unsaved,
            false,
        );
        if let Err(error) = commit(ops) {
            if let Ok(mut inner) = self.lock() {
                inner.unsaved |= unsaved;
            }
            return Err(error);
        }
        let mut inner = self.lock().map_err(super::super::storage)?;
        inner.state = Some(change.state);
        inner.history = false;
        if change.clears {
            inner.head = change
                .through
                .max(inner.state.as_ref().map_or(0, |s| s.acked));
            // The numbers start again, so an earlier flush covers none of them.
            self.flushed.store(0, std::sync::atomic::Ordering::Release);
            inner.retained = change.added;
            inner.blocked = false;
        } else {
            inner.retained = inner.retained.saturating_sub(change.released);
            inner.head = inner.head.max(inner.state.as_ref().map_or(0, |s| s.acked));
        }
        let (acked, head) = (inner.state.as_ref().map_or(0, |s| s.acked), inner.head);
        drop(inner);
        // A crash before this removal leaves the files; the next open removes them.
        for path in &change.remove {
            let _ = files::remove(path);
        }
        if change.clears {
            let _ = files::sweep(&self.files, acked, head);
        }
        Ok(())
    }
}

/// Where the first part of `ops` ends: at most `CLEAR_PART` operations and `CLEAR_PART_BYTES`
/// of bodies. `ops.len()` when one commit holds them all.
fn part_end(ops: &[HomeMutation]) -> usize {
    let mut bytes = 0usize;
    for (index, op) in ops.iter().enumerate() {
        bytes = bytes.saturating_add(op.body.as_ref().map_or(0, Vec::len));
        if index >= CLEAR_PART || (index > 0 && bytes > CLEAR_PART_BYTES) {
            return index;
        }
    }
    ops.len()
}

//! The log on the prefix before the present one, read to its end beside the new log.
//!
//! A snapshot first moves the log to a new prefix. The old one then takes no more files, and it
//! keeps its log until the snapshot after the next move is complete. This device writes to the
//! new prefix at once. It reads a writer there once it holds all that the writer sent before.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use app_identity_crypto::hex_lower;
use cloud_log_storage::{CloudLogLocation, StreamRegistry};

use super::super::reader::{snapshot, Pass, Source, StreamOutcome};
use super::super::{paths, AdmissionError, OwnerProgress, OwnerTurn};
use super::prefix::{last_snapshot, remove_if_exists};
use super::DevDriver;
use crate::host::Host;

pub(super) struct Tail {
    progress: OwnerProgress,
    /// `None` until it is read again after a restart.
    roster: Option<StreamRegistry>,
    /// The writers read to their end. A restart reads their end again.
    done: BTreeSet<String>,
    file: PathBuf,
}

impl Tail {
    /// Keep `progress` as the tail before the driver moves on.
    pub(super) fn begin(
        progress: &OwnerProgress,
        roster: StreamRegistry,
        cursor_file: &Path,
    ) -> Result<Self, String> {
        let file = paths::tail_for_cursor(cursor_file);
        progress.persist(&file)?;
        Ok(Self {
            progress: progress.clone(),
            roster: Some(roster),
            done: BTreeSet::new(),
            file,
        })
    }

    /// The tail that a restart left. One that does not lead to `present` is out of date.
    pub(super) fn load(
        cursor_file: &Path,
        present: &OwnerProgress,
    ) -> Result<Option<Self>, String> {
        let file = paths::tail_for_cursor(cursor_file);
        if !file.exists() {
            return Ok(None);
        }
        let progress = OwnerProgress::load(&file)?;
        if progress.creation_id != present.creation_id
            || progress.prefix_epoch.checked_add(1) != Some(present.prefix_epoch)
        {
            remove_if_exists(&file).map_err(String::from)?;
            return Ok(None);
        }
        Ok(Some(Self {
            progress,
            roster: None,
            done: BTreeSet::new(),
            file,
        }))
    }

    /// Whether the storage still keeps this log.
    pub(super) fn is_kept(&self, at: &CloudLogLocation) -> bool {
        last_snapshot(at).prefix_epoch <= self.progress.prefix_epoch.saturating_add(1)
    }

    /// Whether nothing of the writer `stream` is left to read here.
    pub(super) fn is_done(&self, stream: &str) -> bool {
        self.done.contains(stream)
            || self
                .roster
                .as_ref()
                .is_some_and(|roster| !roster.streams.iter().any(|row| row.stream == stream))
    }

    pub(super) fn remove(self) -> Result<(), AdmissionError> {
        remove_if_exists(&self.file)
    }
}

impl DevDriver {
    /// Whether another device of the owner may have decided a proposal in entries that are
    /// still to be read in the old log.
    pub(super) fn tail_may_hold_decisions(&self) -> bool {
        let Some(tail) = &self.tail else {
            return false;
        };
        let owner = hex_lower(&self.owner_verify.to_bytes());
        let own = self.node_writer.as_ref().map(|row| row.stream.as_str());
        tail.roster.as_ref().is_none_or(|roster| {
            let mut rows = roster.streams.iter();
            rows.any(|row| {
                row.signer == owner
                    && Some(row.stream.as_str()) != own
                    && !tail.done.contains(&row.stream)
            })
        })
    }

    /// Read on in the old log. Returns the writers that are not at their end yet.
    pub(super) async fn read_tail(
        &mut self,
        host: &Host,
    ) -> Result<Vec<(String, StreamOutcome)>, AdmissionError> {
        let Some(mut tail) = self.tail.take() else {
            return Ok(Vec::new());
        };
        let read = self.read_tail_files(host, &mut tail).await;
        self.tail = Some(tail);
        // A missing file is the end of a log only while the storage keeps that log. So this
        // comes after the read.
        let at = self.write.fetch_location(&self.database_id).await?;
        if self.tail.as_ref().is_some_and(|tail| !tail.is_kept(&at)) {
            self.move_to(host, at).await?;
            return Ok(Vec::new());
        }
        let (pass, own) = read?;
        let Some(tail) = self.tail.as_mut() else {
            return Ok(Vec::new());
        };
        let mut left = Vec::new();
        for (stream, read) in pass.reads {
            if read.state == StreamOutcome::Idle {
                tail.done.insert(stream);
            } else {
                left.push((stream, read.state));
            }
        }
        if let Some(error) = pass.failed {
            return Err(error.into());
        }
        let ended = tail.roster.as_ref().is_some_and(|roster| {
            let mut rows = roster.streams.iter();
            rows.all(|row| row.stream == own || tail.done.contains(&row.stream))
        });
        if ended {
            if let Some(tail) = self.tail.take() {
                tail.remove()?;
            }
        }
        Ok(left)
    }

    async fn read_tail_files(
        &self,
        host: &Host,
        tail: &mut Tail,
    ) -> Result<(Pass, String), AdmissionError> {
        let Tail {
            progress,
            roster,
            done,
            file,
        } = tail;
        let roster = if let Some(roster) = roster {
            roster
        } else {
            let prefix = progress.prefix.clone();
            let source = self.source_at(prefix.as_deref());
            let (found, _) =
                snapshot::roster(&source, &self.database_id, &self.owner_verify).await?;
            roster.insert(found)
        };
        let turn = OwnerTurn {
            database_id: &self.database_id,
            read: &self.read,
            write: &self.write,
            attachment_relay: &self.attachment_relay,
            journal: &self.paths.bundle_journal,
            cursor_file: file,
            owner: self.write.owner_locator(),
            read_key: &self.content_key,
            shared: self.shared,
        };
        let due = |stream: &str| !done.contains(stream);
        turn.read_log(host, roster, progress, due).await
    }

    pub(super) fn source_at<'a>(&'a self, prefix: Option<&'a str>) -> Source<'a> {
        Source {
            read: &self.read,
            locator: self.write.owner_locator(),
            prefix,
            key: &self.content_key,
            attachment_relay: &self.attachment_relay,
        }
    }
}

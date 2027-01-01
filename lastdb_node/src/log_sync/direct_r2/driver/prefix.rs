//! Follow the log of a database to a newer prefix.

use std::fs;
use std::io;

use cloud_log_storage::{CloudLogLocation, OwnedDatabase, SnapshotCursor, SnapshotPlace};
use fold_db::storage::disk_backup::accepted::OwnStream;
use mutation_log::NodeKey;

use super::super::reader::snapshot;
use super::super::registration::Registration;
use super::super::AdmissionError;
use super::tail::Tail;
use super::DevDriver;
use crate::host::{databases, Host};
use crate::log_sync::personal::direct_snapshot::{files, SelectedSnapshot};

/// Where the last complete snapshot is.
pub(super) fn last_snapshot(at: &CloudLogLocation) -> SnapshotPlace {
    at.snapshot.clone().unwrap_or_else(|| SnapshotPlace {
        prefix: at.prefix.clone(),
        prefix_epoch: at.prefix_epoch,
    })
}

impl DevDriver {
    /// Ask the directory where the database is now, and go there.
    ///
    /// Returns `Ok(true)` if the driver moved, `Ok(false)` if nothing changed.
    pub(super) async fn sync_prefix(&mut self, host: &Host) -> Result<bool, AdmissionError> {
        let at = self.write.fetch_location(&self.database_id).await?;
        self.move_to(host, at).await
    }

    /// After a failed metadata refresh at enroll time, follow the current prefix or
    /// report that this node is no longer a member.
    pub(super) async fn follow_current_prefix(
        &mut self,
        host: &Host,
        error: String,
    ) -> Result<(), String> {
        match self.sync_prefix(host).await {
            Ok(true) => self.refresh_metadata(true).await,
            Ok(false) => Err(error),
            Err(moved) if moved.is_forbidden() => {
                Err(super::super::texts::NO_LONGER_MEMBER.to_owned())
            }
            Err(moved) => Err(moved.into()),
        }
    }

    /// Go one prefix on, or start again from the last snapshot when the logs in between are
    /// gone.
    pub(super) async fn move_to(
        &mut self,
        host: &Host,
        at: CloudLogLocation,
    ) -> Result<bool, AdmissionError> {
        let here = self.progress.prefix_epoch;
        if at.prefix_epoch < here {
            return Err(AdmissionError::text(
                "direct R2 location rolled back to an older prefix epoch",
            ));
        }
        let last = last_snapshot(&at);
        if self.tail.as_ref().is_some_and(|tail| !tail.is_kept(&at)) {
            return self.start_from(host, last).await;
        }
        if at.prefix_epoch == here {
            if at.prefix.is_none() || at.prefix == self.progress.prefix {
                return self.announce_missing_writer().await;
            }
            return self.start_from(host, last).await;
        }
        let next = [
            (at.prefix, at.prefix_epoch),
            (last.prefix.clone(), last.prefix_epoch),
        ]
        .into_iter()
        .find(|(_, epoch)| here.checked_add(1) == Some(*epoch));
        let Some((Some(prefix), epoch)) = next else {
            return self.start_from(host, last).await;
        };
        if self.tail.is_some() {
            // The log before this one comes first.
            return Ok(false);
        }
        let old = self.progress.prefix.clone();
        let source = self.source_at(old.as_deref());
        let found = snapshot::find_roster(&source, &self.database_id, &self.owner_verify).await?;
        let Some((roster, _)) = found else {
            return self.start_from(host, last).await;
        };
        self.tail = Some(Tail::begin(
            &self.progress,
            roster,
            &self.paths.cursor_file,
        )?);
        // Each writer goes on after what the store holds of it, in file 1.
        self.enter(prefix, epoch, Vec::new()).await?;
        Ok(true)
    }

    /// Replace the store with the snapshot at `place` and read on from there.
    async fn start_from(
        &mut self,
        host: &Host,
        place: SnapshotPlace,
    ) -> Result<bool, AdmissionError> {
        let prefix = place
            .prefix
            .ok_or_else(|| AdmissionError::text("direct R2 has no prefix to start again from"))?;
        let source = self.source_at(Some(prefix.as_str()));
        let (selected, _) = snapshot::select(&source, &self.database_id, &self.owner_verify)
            .await?
            .ok_or_else(|| AdmissionError::text("direct R2 new prefix has no snapshot"))?;
        self.reinstall_from_snapshot(host, &prefix, place.prefix_epoch, &selected)
            .await?;
        if let Some(tail) = self.tail.take() {
            tail.remove()?;
        }
        // The stream of this device goes on after its own store.
        let own = self.node_writer.as_ref().map(|row| row.stream.as_str());
        let cursors = selected.manifest.cursors.iter();
        let cursors = cursors
            .filter(|cursor| Some(cursor.stream.as_str()) != own)
            .cloned()
            .collect();
        self.enter(prefix, place.prefix_epoch, cursors).await?;
        Ok(true)
    }

    /// Go on at `prefix`. What was staged for the old one is staged again from the spool.
    async fn enter(
        &mut self,
        prefix: String,
        epoch: u64,
        cursors: Vec<SnapshotCursor>,
    ) -> Result<(), AdmissionError> {
        remove_if_exists(&self.paths.bundle_journal)?;
        remove_if_exists(&self.registration_journal())?;
        let mut next = self.progress.clone();
        next.prefix = Some(prefix.clone());
        next.prefix_epoch = epoch;
        next.generation.clone_from(&prefix);
        next.streams = cursors
            .into_iter()
            .map(|cursor| (cursor.stream.clone(), cursor))
            .collect();
        next.ends.clear();
        next.persist(&self.paths.cursor_file)?;
        self.progress = next;
        self.write.set_prefix(Some(prefix.clone()));
        self.navigation.switch_prefix(prefix, epoch);
        self.quiet.clear();
        self.held.clear();
        self.announce_missing_writer().await?;
        tracing::info!(
            target: "lastdbd::log_sync",
            id = self.database_id,
            epoch,
            "direct R2 went on to a newer prefix"
        );
        Ok(())
    }

    /// Stage and atomically adopt a snapshot when the logs this device still needed are gone.
    /// Refuses if local unpushed writes are still in the spool so no local edits are lost.
    async fn reinstall_from_snapshot(
        &self,
        host: &Host,
        new_prefix: &str,
        prefix_epoch: u64,
        selected: &SelectedSnapshot,
    ) -> Result<(), AdmissionError> {
        let id = self.database_id.as_str();
        let Some(database) = host.databases.get(id) else {
            return Err(AdmissionError::text(
                "direct R2 database is not open while catching up from rotated snapshot",
            ));
        };
        let status = database.store.db_ops().native_runtime().accepted_status();
        if status.head > status.acked {
            return Err(AdmissionError::text(
                "direct R2 rotated snapshot is ahead of local store with unpushed local writes",
            ));
        }
        let row = host
            .owned
            .row_of(id)
            .ok_or_else(|| AdmissionError::text("direct R2 database missing from registry"))?;
        let entry = databases::Entry::of_registry(
            &host.home,
            &row,
            id == host.owned.default_id(),
            true,
            false,
        )
        .map_err(AdmissionError::from)?;
        let staging = entry
            .folder
            .with_file_name(format!("{id}.prefix-stage-{prefix_epoch}"));
        let _ = fs::remove_dir_all(&staging);
        let owned_db = OwnedDatabase {
            database_id: id.to_owned(),
            creation_id: selected.latest.creation_id.clone(),
        };
        files::stage_with_key_at(
            &self.read,
            self.write.owner_locator(),
            Some(new_prefix),
            &self.content_key,
            &owned_db,
            selected,
            &staging,
        )
        .await
        .map_err(AdmissionError::from)?;

        let backup = entry
            .folder
            .with_file_name(format!("{id}.prefix-old-{prefix_epoch}"));
        let _ = fs::remove_dir_all(&backup);
        host.databases.hold(id);
        let evicted = host.databases.evict_held(
            id,
            "catching up from rotated Direct Sync snapshot".to_owned(),
        );
        // Re-establish the hold after eviction so no requests reach the replacement until
        // snapshot adoption finishes.
        host.databases.hold(id);
        let own = match evicted {
            Some(old) => {
                let live_status = old.store.db_ops().native_runtime().accepted_status();
                let own_stream = self.capture_own_stream(&old.store, live_status.acked).await;
                let _ = old.store.shutdown().await;
                if live_status.head > live_status.acked {
                    let _ = fs::remove_dir_all(&staging);
                    let _ = Box::pin(host.install_restored(entry)).await;
                    host.databases.release(id);
                    return Err(AdmissionError::text(
                        "direct R2 local writes arrived during snapshot catch-up; aborting swap",
                    ));
                }
                own_stream
            }
            None => None,
        };
        self.swap_and_adopt(host, &entry, &staging, &backup, selected, own)
            .await?;
        tracing::info!(
            target: "lastdbd::log_sync",
            id,
            epoch = prefix_epoch,
            "direct R2 caught up offline device from rotated snapshot"
        );
        Ok(())
    }

    async fn capture_own_stream(
        &self,
        store: &fold_db::fold_db_core::FoldDB,
        sent: u64,
    ) -> Option<OwnStream> {
        let head = store.mutation_manager().local_stream_head().await.ok()??;
        if head.seq == 0 {
            return None;
        }
        Some(OwnStream {
            head,
            sent,
            unsent: Vec::new(),
        })
    }

    async fn swap_and_adopt(
        &self,
        host: &Host,
        entry: &databases::Entry,
        staging: &std::path::Path,
        backup: &std::path::Path,
        selected: &SelectedSnapshot,
        own: Option<OwnStream>,
    ) -> Result<(), AdmissionError> {
        let id = entry.id.as_str();
        let outcome: Result<(), String> = async {
            swap_store_dirs(&entry.folder, staging, backup)?;
            Box::pin(host.install_restored(entry.clone())).await?;
            let new_db = host
                .databases
                .get(id)
                .ok_or("reinstalled direct R2 store is not open")?;
            let owner_node = NodeKey::from_bytes(self.owner_verify.to_bytes());
            let creation =
                snapshot::adopt_with_own(&new_db.store, id, owner_node, selected, own).await?;
            if let Some(author) = crate::database_author::of(&host.home, id) {
                author.bind_creation_entry(&creation)?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = outcome {
            if let Some(bad) = host.databases.evict_held(id, error.clone()) {
                let _ = bad.store.shutdown().await;
            }
            host.databases.hold(id);
            let _ = restore_backup_dir(&entry.folder, backup);
            let _ = fs::remove_dir_all(staging);
            let _ = Box::pin(host.install_restored(entry.clone())).await;
            host.databases.release(id);
            return Err(AdmissionError::from(error));
        }
        let _ = fs::remove_dir_all(backup);
        host.databases.release(id);
        Ok(())
    }

    fn registration_journal(&self) -> std::path::PathBuf {
        super::super::paths::registration_for_cursor(&self.paths.cursor_file)
    }

    /// Register the writer of this device where it is not listed yet. True if it was missing.
    async fn announce_missing_writer(&mut self) -> Result<bool, AdmissionError> {
        if self.navigation.current().is_none() {
            self.navigation
                .refresh(&self.read, &self.content_key, &self.owner_verify, true)
                .await?;
        }
        let Some(writer) = self.node_writer.clone() else {
            return Ok(false);
        };
        let roster = self
            .roster()
            .ok_or_else(|| AdmissionError::text("missing direct R2 roster on new prefix"))?
            .clone();
        if roster.streams.iter().any(|row| row.stream == writer.stream) {
            return Ok(false);
        }
        let request = Registration {
            database: &self.database_id,
            write: &self.write,
            signer: &self.signing_key,
            key: &self.content_key,
            progress: &self.progress,
        };
        request
            .publish(&self.registration_journal(), &writer, &roster)
            .await?;
        self.navigation
            .refresh(&self.read, &self.content_key, &self.owner_verify, true)
            .await?;
        Ok(true)
    }
}

pub(super) fn remove_if_exists(path: &std::path::Path) -> Result<(), AdmissionError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(AdmissionError::text(
            "cannot clear stale direct R2 journal after prefix rotation",
        )),
    }
}

fn swap_store_dirs(
    live: &std::path::Path,
    staging: &std::path::Path,
    backup: &std::path::Path,
) -> Result<(), String> {
    if live.exists() {
        fs::rename(live, backup).map_err(|_| "cannot move existing store aside for snapshot")?;
    }
    if fs::rename(staging, live).is_err() {
        let _ = restore_backup_dir(live, backup);
        return Err("cannot install staged rotated snapshot".into());
    }
    Ok(())
}

fn restore_backup_dir(live: &std::path::Path, backup: &std::path::Path) -> io::Result<()> {
    if backup.exists() {
        if live.exists() {
            fs::remove_dir_all(live)?;
        }
        fs::rename(backup, live)?;
    }
    Ok(())
}

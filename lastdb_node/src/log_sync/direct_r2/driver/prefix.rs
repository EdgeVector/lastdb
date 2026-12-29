//! Switch a running Direct Sync driver to a newer snapshot prefix from DynamoDB (`frame_relay`).

use std::fs;
use std::io;

use cloud_log_storage::{OwnedDatabase, FIRST_BUNDLE_INDEX};
use fold_db::storage::disk_backup::accepted::OwnStream;
use mutation_log::NodeKey;

use super::super::reader::{snapshot, Source};
use super::super::registration::Registration;
use super::super::AdmissionError;
use super::DevDriver;
use crate::host::{databases, Host};
use crate::log_sync::personal::direct_snapshot::{files, SelectedSnapshot};

impl DevDriver {
    /// Query DynamoDB (`/relay/v5/cloud-log/location`) for the active prefix and, if the
    /// database has moved to a newer `prefix_epoch`, transition local navigation, progress,
    /// and writer registration to the new prefix.
    ///
    /// Returns `Ok(true)` if the driver switched to a newer prefix, `Ok(false)` if unchanged.
    pub(super) async fn sync_prefix(&mut self, host: &Host) -> Result<bool, AdmissionError> {
        let loc = self.write.fetch_location(&self.database_id).await?;
        let Some(new_prefix) = loc.prefix else {
            return Ok(false);
        };
        if loc.prefix_epoch <= self.progress.prefix_epoch
            && self.progress.prefix.as_deref() == Some(new_prefix.as_str())
        {
            return Ok(false);
        }
        if loc.prefix_epoch < self.progress.prefix_epoch {
            return Err(AdmissionError::text(
                "direct R2 location rolled back to an older prefix epoch",
            ));
        }

        // Switch writer and navigation cache to the new prefix.
        self.write.set_prefix(Some(new_prefix.clone()));
        self.navigation
            .switch_prefix(new_prefix.clone(), loc.prefix_epoch);

        let source = Source {
            read: &self.read,
            locator: self.write.owner_locator(),
            prefix: Some(new_prefix.as_str()),
            key: &self.content_key,
            attachment_relay: &self.attachment_relay,
        };
        let (selected, _) = snapshot::select(&source, &self.database_id, &self.owner_verify)
            .await
            .map_err(AdmissionError::from)?
            .ok_or_else(|| AdmissionError::text("direct R2 new prefix has no snapshot"))?;
        if !self.is_local_caught_up(host, &selected).await? {
            self.reinstall_from_snapshot(host, &new_prefix, loc.prefix_epoch, &selected)
                .await?;
        }

        // Update durable progress to the new prefix/generation. Streams present in the
        // snapshot start at bundle 1 after the snapshot's cursor; other writers re-seed
        // their mutation_seq from the native store's ReplayStreamHead via `hold_position`.
        let mut next_progress = self.progress.clone();
        next_progress.prefix = Some(new_prefix.clone());
        next_progress.prefix_epoch = loc.prefix_epoch;
        next_progress.generation = new_prefix;
        next_progress.streams = selected
            .manifest
            .cursors
            .iter()
            .map(|cursor| {
                let mut reset = cursor.clone();
                reset.next_bundle_index = FIRST_BUNDLE_INDEX;
                (reset.stream.clone(), reset)
            })
            .collect();
        next_progress
            .persist(&self.paths.cursor_file)
            .map_err(AdmissionError::from)?;
        self.progress = next_progress;

        // Drop stale journals sealed for the previous prefix so the next upload re-stages
        // against the new prefix cleanly.
        remove_if_exists(&self.paths.bundle_journal)?;
        let reg_journal = super::super::paths::registration_for_cursor(&self.paths.cursor_file);
        remove_if_exists(&reg_journal)?;

        self.navigation
            .refresh(&self.read, &self.content_key, &self.owner_verify, true)
            .await
            .map_err(AdmissionError::from)?;

        self.re_register_writer(&reg_journal).await?;
        self.quiet.clear();
        tracing::info!(
            target: "lastdbd::log_sync",
            id = self.database_id,
            epoch = loc.prefix_epoch,
            "direct R2 switched to rotated snapshot prefix"
        );
        Ok(true)
    }

    /// True when the local store has already applied every mutation in `selected.manifest.cursors`.
    async fn is_local_caught_up(
        &self,
        host: &Host,
        selected: &SelectedSnapshot,
    ) -> Result<bool, AdmissionError> {
        let Some(database) = host.databases.get(&self.database_id) else {
            return Err(AdmissionError::text(
                "direct R2 database is not open while switching prefix",
            ));
        };
        let heads = database
            .store
            .db_ops()
            .native_runtime()
            .stream_head_rows()
            .await
            .map_err(|error| AdmissionError::text(error.to_string()))?;
        for cursor in &selected.manifest.cursors {
            let Some(row) = selected
                .roster
                .streams
                .iter()
                .find(|row| row.stream == cursor.stream)
            else {
                return Err(AdmissionError::text(
                    "direct R2 rotated snapshot cursor missing from roster",
                ));
            };
            let key = format!("{}:{}", row.signer, row.stream);
            let local_seq = heads
                .iter()
                .find(|(name, _)| *name == key)
                .map_or(0, |(_, head)| head.seq);
            if cursor.next_mutation_seq > local_seq.saturating_add(1) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Re-stage and atomically adopt the rotated prefix's snapshot when this device was
    /// offline across a rotation and fell behind the snapshot. Refuses if local unpushed
    /// writes are still in the spool so no local edits are lost.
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
        let writer = self.node_writer.as_ref()?;
        let heads = store
            .db_ops()
            .native_runtime()
            .stream_head_rows()
            .await
            .ok()?;
        let key = format!("{}:{}", writer.signer, writer.stream);
        let (_, head) = heads.into_iter().find(|(name, _)| *name == key)?;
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

    async fn re_register_writer(
        &mut self,
        reg_journal: &std::path::Path,
    ) -> Result<(), AdmissionError> {
        let Some(writer) = self.node_writer.clone() else {
            return Ok(());
        };
        let roster = self
            .roster()
            .ok_or_else(|| AdmissionError::text("missing direct R2 roster on new prefix"))?
            .clone();
        if roster.streams.iter().any(|row| row.stream == writer.stream) {
            return Ok(());
        }
        let request = Registration {
            database: &self.database_id,
            write: &self.write,
            signer: &self.signing_key,
            key: &self.content_key,
            progress: &self.progress,
        };
        request
            .publish(reg_journal, &writer, &roster)
            .await
            .map_err(AdmissionError::from)?;
        self.navigation
            .refresh(&self.read, &self.content_key, &self.owner_verify, true)
            .await
            .map_err(AdmissionError::from)
    }
}

fn remove_if_exists(path: &std::path::Path) -> Result<(), AdmissionError> {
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

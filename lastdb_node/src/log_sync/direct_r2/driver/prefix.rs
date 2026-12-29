//! Switch a running Direct Sync driver to a newer snapshot prefix from DynamoDB (`frame_relay`).

use std::fs;
use std::io;

use cloud_log_storage::FIRST_BUNDLE_INDEX;

use super::super::reader::{snapshot, Source};
use super::super::registration::Registration;
use super::super::AdmissionError;
use super::DevDriver;
use crate::host::Host;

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
        self.verify_local_caught_up(host, &selected).await?;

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

    /// Refuse to advance cursors past mutations this device has never applied locally.
    async fn verify_local_caught_up(
        &self,
        host: &Host,
        selected: &crate::log_sync::personal::direct_snapshot::SelectedSnapshot,
    ) -> Result<(), AdmissionError> {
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
                return Err(AdmissionError::text(
                    "direct R2 rotated snapshot is ahead of local store; re-sync from snapshot required",
                ));
            }
        }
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

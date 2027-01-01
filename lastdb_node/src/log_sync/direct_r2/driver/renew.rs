//! When this database gets a newer snapshot.
//!
//! The log moves to a fresh prefix first. The snapshot is cut once this device holds everything
//! that is on the old one and everything it wrote itself is in the new log. It goes up beside
//! the new log. A signed member removal also forces a new prefix after that member's access ends.

use std::time::{Duration, Instant};

use app_identity_crypto::hex_lower;
use cloud_log_storage::{
    directory::{stream_tag, AnnouncementKind},
    WriteTarget, FIRST_BUNDLE_INDEX,
};
use fold_db::storage::disk_pack::WritePause;

use super::super::{facts, AdmissionError, OwnerTurn};
use super::DevDriver;
use crate::host::Host;
use crate::log_sync::chain_grant::now_ms;
use crate::log_sync::cutoff_snapshot::{self, Cutoff};
use crate::log_sync::personal::cited;
use crate::log_sync::personal::direct_snapshot::renew::{
    busy, select, Renewal, Renewals, Turn, AGAIN,
};

/// The longest that a local write waits for a cut.
const PAUSE_LIMIT: Duration = Duration::from_secs(3);

impl DevDriver {
    /// Take the next step to a newer snapshot when one is due. Returns when to look again.
    pub(super) async fn renew(&mut self, host: &Host) -> Option<Duration> {
        if self.tail.is_some() {
            return None;
        }
        let cutoff = match self.member_cutoff(host).await {
            Ok(cutoff) => cutoff,
            Err(error) => {
                tracing::warn!(
                    target: "lastdbd::log_sync",
                    %error,
                    database = %self.database_id,
                    "direct R2 member-cutoff was not computed"
                );
                Cutoff::default()
            }
        };
        let mut renewals = std::mem::take(&mut self.renewals);
        let step = self.renew_with(host, &mut renewals, cutoff.due).await;
        let again = step.unwrap_or_else(|error| {
            renewals.failed(host, &self.database_id, &error);
            None
        });
        self.renewals = renewals;
        match (again, cutoff.again) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        }
    }

    async fn member_cutoff(&self, host: &Host) -> Result<Cutoff, String> {
        let Some(database) = host.databases.get(&self.database_id) else {
            return Ok(Cutoff::default());
        };
        let book = cited::grant_book(&database.store).await?;
        let covered = cutoff_snapshot::covered(&host.home, &self.database_id)?;
        Ok(cutoff_snapshot::pending(&book, covered, now_ms()))
    }

    async fn renew_with(
        &mut self,
        host: &Host,
        renewals: &mut Renewals,
        due: bool,
    ) -> Result<Option<Duration>, String> {
        let Some(turn) = self.renewal_turn(host) else {
            return Ok(None);
        };
        if !due && !renewals.wanted(&turn).await {
            return Ok(None);
        }
        if busy() {
            return Ok(Some(AGAIN));
        }
        self.refresh_metadata(true).await?;
        let at = self.write.fetch_location(&self.database_id).await?;
        if at.prefix_epoch != self.progress.prefix_epoch {
            // Another device opened a prefix.
            self.move_to(host, at).await?;
            return Ok(Some(Duration::ZERO));
        }
        let Some(turn) = self.renewal_turn(host) else {
            return Ok(None);
        };
        if let Some(from) = at.snapshot {
            let prior = select(&turn, from.prefix.clone(), None).await?;
            let pause = self.send_rest(host, renewals).await;
            let Some(turn) = self.renewal_turn(host) else {
                return Ok(None);
            };
            let again = renewals.renew(&turn, (from, prior)).await;
            drop(pause);
            // A removal still needs a prefix this device opens after the grant end.
            return Ok(if due { Some(Duration::ZERO) } else { again });
        }
        if turn.latest.is_none() {
            // It became complete just now. The next look shows it.
            return Ok(Some(AGAIN));
        }
        // Another device may have taken one since.
        if !due && !renewals.wanted(&turn).await {
            return Ok(None);
        }
        self.open_prefix(host).await?;
        renewals.opened();
        Ok(Some(Duration::ZERO))
    }

    /// A cut needs a moment when all that this device wrote is in the log. A busy device has none
    /// of its own, so new writes wait while the last files go up. They go on once the cut is
    /// pinned, before a file of the snapshot is written.
    async fn send_rest(&mut self, host: &Host, renewals: &mut Renewals) -> Option<WritePause> {
        let database = host.databases.get(&self.database_id)?;
        let roster = self.navigation.current()?.roster.clone();
        if !renewals.may_pause() {
            return None;
        }
        let runtime = database.store.db_ops().native_runtime();
        // The cut meets a failure again and reports it.
        let pause = runtime.pause_writes(PAUSE_LIMIT).await.ok()?;
        let started = Instant::now();
        let turn = OwnerTurn {
            database_id: &self.database_id,
            read: &self.read,
            write: &self.write,
            attachment_relay: &self.attachment_relay,
            journal: &self.paths.bundle_journal,
            cursor_file: &self.paths.cursor_file,
            owner: self.write.owner_locator(),
            read_key: &self.content_key,
            shared: self.shared,
        };
        while started.elapsed() < PAUSE_LIMIT {
            match turn.send_next(host, &roster, &mut self.progress).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    // The next step meets it again.
                    let error = String::from(error);
                    tracing::debug!(target: "lastdbd::log_sync", %error, "nothing sent before a cut");
                    break;
                }
            }
        }
        Some(pause)
    }

    /// Move the log to a fresh prefix, whose snapshot this device sends next.
    async fn open_prefix(&mut self, host: &Host) -> Result<(), AdmissionError> {
        let started = now_ms();
        let writer = self
            .node_writer
            .clone()
            .ok_or("a direct R2 snapshot needs the writer of this device")?;
        let prefix = hex_lower(&rand::random::<[u8; 32]>());
        let sealed = facts::seal_registration_at(
            &self.signing_key,
            &self.content_key,
            &facts::RegistrationScope {
                locator: self.write.owner_locator(),
                database: &self.database_id,
                prefix: Some(prefix.as_str()),
                creation: &self.progress.creation_id,
                generation: &prefix,
            },
            &writer,
        )?;
        let kind = AnnouncementKind::Register {
            stream_tag: stream_tag(&writer.stream)?,
        };
        self.write
            .with_prefix(Some(prefix.clone()))
            .publish_fact(&self.database_id, kind, &sealed)
            .await?;
        let rows = self.roster().map(|roster| roster.streams.as_slice());
        let ends = rows
            .unwrap_or_default()
            .iter()
            .map(|row| WriteTarget::Bundle {
                database_id: self.database_id.clone(),
                generation: self.progress.generation.clone(),
                stream: row.stream.clone(),
                bundle_index: FIRST_BUNDLE_INDEX,
            })
            .collect();
        self.write
            .open_prefix(&self.database_id, self.progress.prefix_epoch, &prefix, ends)
            .await?;
        if let Err(error) = cutoff_snapshot::cover(&host.home, &self.database_id, started) {
            tracing::warn!(
                target: "lastdbd::log_sync",
                %error,
                database = %self.database_id,
                "direct R2 member-cutoff watermark was not saved"
            );
        }
        self.sync_prefix(host).await?;
        Ok(())
    }

    fn renewal_turn<'a>(&'a self, host: &'a Host) -> Option<Turn<'a>> {
        let held = self.navigation.current()?;
        Some(Turn {
            host,
            id: &self.database_id,
            read: &self.read,
            relay: &self.attachment_relay,
            paths: &self.paths,
            latest: held.latest.as_ref(),
            roster: &held.roster,
            progress: &self.progress,
            writer: self
                .node_writer
                .as_ref()
                .map(|writer| writer.stream.as_str()),
        })
    }

    /// The snapshot that the last step cut, to publish beside the turns.
    pub(in crate::log_sync::direct_r2) fn take_renewal(&mut self) -> Option<Renewal> {
        self.renewals.take()
    }
}

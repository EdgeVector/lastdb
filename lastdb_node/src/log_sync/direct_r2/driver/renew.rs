//! When this database gets a newer snapshot.
//!
//! The log moves to a fresh prefix first. The snapshot is cut once this device holds everything
//! that is on the old one, and goes up beside the new log.

use std::time::Duration;

use app_identity_crypto::hex_lower;
use cloud_log_storage::{
    directory::{stream_tag, AnnouncementKind},
    WriteTarget, FIRST_BUNDLE_INDEX,
};

use super::super::{facts, AdmissionError};
use super::DevDriver;
use crate::host::Host;
use crate::log_sync::personal::direct_snapshot::renew::{busy, Renewal, Renewals, Turn, AGAIN};

impl DevDriver {
    /// Take the next step to a newer snapshot when one is due. Returns when to look again.
    pub(super) async fn renew(&mut self, host: &Host) -> Option<Duration> {
        if self.tail.is_some() {
            return None;
        }
        let mut renewals = std::mem::take(&mut self.renewals);
        let step = self.renew_with(host, &mut renewals).await;
        let again = step.unwrap_or_else(|error| {
            renewals.failed(host, &self.database_id, &error);
            None
        });
        self.renewals = renewals;
        again
    }

    async fn renew_with(
        &mut self,
        host: &Host,
        renewals: &mut Renewals,
    ) -> Result<Option<Duration>, String> {
        let Some(turn) = self.renewal_turn(host) else {
            return Ok(None);
        };
        if !renewals.wanted(&turn).await {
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
            return Ok(renewals.renew(&turn, from).await);
        }
        if turn.latest.is_none() {
            // It became complete just now. The next look shows it.
            return Ok(Some(AGAIN));
        }
        // Another device may have taken one since.
        if !renewals.wanted(&turn).await {
            return Ok(None);
        }
        self.open_prefix(host).await?;
        renewals.opened();
        Ok(Some(Duration::ZERO))
    }

    /// Move the log to a fresh prefix, whose snapshot this device sends next.
    async fn open_prefix(&mut self, host: &Host) -> Result<(), AdmissionError> {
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

//! When this database gets a newer snapshot.

use std::time::Duration;

use super::DevDriver;
use crate::host::Host;
use crate::log_sync::personal::direct_snapshot::renew::{Renewal, Turn};

impl DevDriver {
    /// Cut a newer snapshot when one is due. Returns when to look again if it could not.
    pub(super) async fn renew(&mut self, host: &Host) -> Option<Duration> {
        let mut renewals = std::mem::take(&mut self.renewals);
        let wanted = match self.renewal_turn(host) {
            Some(turn) => renewals.wanted(&turn).await,
            None => false,
        };
        let mut again = None;
        if wanted {
            let fresh = self.refresh_metadata(true).await;
            if let Some(turn) = self.renewal_turn(host) {
                again = match fresh {
                    Ok(()) => renewals.renew(&turn).await,
                    Err(error) => {
                        renewals.failed(&turn, None, &error);
                        None
                    }
                };
            }
        }
        self.renewals = renewals;
        again
    }

    fn renewal_turn<'a>(&'a self, host: &'a Host) -> Option<Turn<'a>> {
        let held = self.navigation.current()?;
        Some(Turn {
            host,
            id: &self.database_id,
            read: &self.read,
            relay: &self.attachment_relay,
            paths: &self.paths,
            latest: held.latest.as_ref()?,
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

//! Check the scope of a turn, and read a log that takes no more files.

use cloud_log_storage::StreamRegistry;

use super::{engine, LocalStream, OwnerProgress, OwnerTurn};
use crate::host::databases::KeySource;
use crate::host::Host;
use crate::log_sync::direct_r2::reader::{Pass, StreamOutcome};
use crate::log_sync::direct_r2::AdmissionError;
use crate::log_sync::personal::{database, Ctx, SyncDatabase};

impl OwnerTurn<'_> {
    /// Read each due peer once and send nothing. Returns the stream of this device too, which
    /// is never read.
    pub(in crate::log_sync) async fn read_log(
        &self,
        host: &Host,
        roster: &StreamRegistry,
        progress: &mut OwnerProgress,
        due: impl Fn(&str) -> bool,
    ) -> Result<(Pass, String), AdmissionError> {
        let lock = engine::turn_lock(&host.home, self.database_id);
        let _guard = lock.lock().await;
        let ctx = self.context(host, roster, progress).await?;
        let pass = self.read_peers(&ctx, roster, progress, due).await;
        Ok((pass, ctx.device_hex.clone()))
    }

    /// Send the next file of this device and read nothing. False when nothing went up.
    pub(in crate::log_sync) async fn send_next(
        &self,
        host: &Host,
        roster: &StreamRegistry,
        progress: &mut OwnerProgress,
    ) -> Result<bool, AdmissionError> {
        let lock = engine::turn_lock(&host.home, self.database_id);
        let _guard = lock.lock().await;
        let ctx = self.context(host, roster, progress).await?;
        let mut rows = roster.streams.iter();
        let Some(own) = rows.find(|row| row.stream == ctx.device_hex) else {
            return Ok(false);
        };
        let sent = self.publish_own(&ctx, roster, progress, own).await?;
        Ok(matches!(
            sent,
            LocalStream::Outcome(StreamOutcome::Advanced)
        ))
    }

    /// The open database of this turn, checked against its roster and cursors. The caller holds
    /// the turn lock.
    pub(super) async fn context<'h>(
        &self,
        host: &'h Host,
        roster: &StreamRegistry,
        progress: &OwnerProgress,
    ) -> Result<Ctx<'h>, AdmissionError> {
        let database = host
            .databases
            .find(self.database_id)
            .ok_or("direct R2 owner database is not open")?
            .map_err(|_| "direct R2 owner database is not serving")?;
        if !host.databases.is_serving(&database)
            || (self.shared && !matches!(&database.keys, KeySource::Link { .. }))
            || (!self.shared && !matches!(&database.keys, KeySource::SeedAndId))
        {
            return Err("direct R2 DEV turn requires an enrolled database".into());
        }
        let creation = database::held_creation(host, &database)
            .await?
            .ok_or("direct R2 driver must install a verified baseline first")?;
        let ctx = Ctx {
            host,
            target: std::sync::Arc::new(SyncDatabase::of(host, &database, creation)?),
            log: None,
        };
        roster.validate()?;
        if roster.creation_id != ctx.creation_entry_id.to_hex()
            || roster.creation_id != progress.creation_id
            || roster.generation != progress.generation
        {
            return Err("direct R2 baseline and verified writer registry disagree".into());
        }
        if progress
            .streams
            .keys()
            .any(|id| !roster.streams.iter().any(|row| row.stream == *id))
        {
            return Err("direct R2 registry lost a writer with a durable cursor".into());
        }
        Ok(ctx)
    }
}

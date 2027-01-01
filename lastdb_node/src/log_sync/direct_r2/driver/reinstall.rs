//! Replace the store with a newer snapshot when the logs this device still needed are gone.

use std::sync::Arc;

use cloud_log_storage::OwnedDatabase;
use mutation_log::NodeKey;

use super::super::reader::snapshot;
use super::super::AdmissionError;
use super::carry::Carried;
use super::DevDriver;
use crate::host::cloud_sync::SnapshotState;
use crate::host::databases::swap::Swap;
use crate::host::databases::{self, Database};
use crate::host::Host;
use crate::log_sync::personal::direct_snapshot::owner::record_selected;
use crate::log_sync::personal::direct_snapshot::{files, SelectedSnapshot};
use crate::log_sync::personal::{held_creation, put_waiting_files, Ctx, SyncDatabase};

impl DevDriver {
    /// Stage and atomically adopt a snapshot. What only this device has goes along
    /// ([`Carried`]). On an error the store is as it was.
    pub(super) async fn reinstall_from_snapshot(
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
        let swap = Swap::begin(&entry.folder).map_err(|error| error.to_string())?;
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
            &swap.staged(),
        )
        .await
        .map_err(AdmissionError::from)?;
        // The apply of a write asks the relay for its file.
        let files_through =
            put_waiting_files(&context(host, &database).await?, &self.attachment_relay).await?;
        drop(database);

        host.databases.hold(id);
        let evicted = host.databases.evict_held(
            id,
            "catching up from rotated Direct Sync snapshot".to_owned(),
        );
        // Re-establish the hold after eviction so no requests reach the replacement until
        // snapshot adoption finishes.
        host.databases.hold(id);
        let Some(old) = evicted else {
            host.databases.release(id);
            return Err("direct R2 database closed during the catch-up".into());
        };
        let outcome = self
            .replace(host, &entry, &swap, selected, (old, files_through))
            .await;
        if let Err(error) = outcome {
            self.put_back(host, &entry, &swap, &error).await;
            host.databases.release(id);
            return Err(error.into());
        }
        host.databases.release(id);
        record_selected(
            host,
            id,
            &self.attachment_relay,
            self.node_writer.as_ref().map(|row| row.stream.as_str()),
            selected,
            SnapshotState::Installed,
        );
        tracing::info!(
            target: "lastdbd::log_sync",
            id,
            epoch = prefix_epoch,
            "direct R2 caught up offline device from rotated snapshot"
        );
        Ok(())
    }

    /// Close the old store, install the new files, and carry over what only this device has.
    /// No handle on either store is left when it returns, so that [`Self::put_back`] can open one.
    async fn replace(
        &self,
        host: &Host,
        entry: &databases::Entry,
        swap: &Swap,
        selected: &SelectedSnapshot,
        (old, files_through): (Arc<Database>, u64),
    ) -> Result<(), String> {
        let id = entry.id.as_str();
        let runtime = old.store.db_ops().native_runtime();
        // Before anything is read, so that a write at any time after it is seen below.
        let head = runtime.accepted_status().head;
        let carried = {
            let ctx = context(host, &old).await?;
            Carried::take(&ctx, (&entry.folder, &swap.kept()), files_through).await
        };
        let closed = old.store.shutdown().await;
        let carried = carried?;
        closed.map_err(|error| format!("the store did not close for the catch-up: {error}"))?;
        // A write that was under way when the store left the table.
        if runtime.accepted_status().head != head {
            return Err("a write arrived during the catch-up".into());
        }
        swap.install()
            .map_err(|error| format!("the snapshot files cannot be put in place: {error}"))?;
        Box::pin(host.install_restored(entry.clone())).await?;
        let new = host
            .databases
            .get(id)
            .ok_or("reinstalled direct R2 store is not open")?;
        let held = carried.held_in(&new.store).await?;
        let owner = NodeKey::from_bytes(self.owner_verify.to_bytes());
        let own = carried.own_after(held.as_ref())?;
        let creation = snapshot::adopt_with_own(&new.store, id, owner, selected, own).await?;
        if let Some(author) = crate::database_author::of(&host.home, id) {
            author.bind_creation_entry(&creation)?;
        }
        let ctx = context(host, &new).await?;
        carried.apply(&ctx, &self.attachment_relay).await?;
        swap.finish()
            .map_err(|error| format!("the files of the old store cannot be dropped: {error}"))
    }

    /// Open the old store again after a catch-up that failed.
    async fn put_back(&self, host: &Host, entry: &databases::Entry, swap: &Swap, cause: &str) {
        let id = entry.id.as_str();
        if let Some(bad) = host.databases.evict_held(id, cause.to_owned()) {
            let _ = bad.store.shutdown().await;
        }
        host.databases.hold(id);
        let put_back = match swap.undo() {
            Ok(()) => Box::pin(host.install_restored(entry.clone())).await,
            Err(error) => Err(error.to_string()),
        };
        if let Err(error) = put_back {
            // The next start puts the old files back.
            tracing::error!(target: "lastdbd::log_sync", id, %error, "the store did not open again after a catch-up");
        }
    }
}

async fn context<'a>(host: &'a Host, database: &Arc<Database>) -> Result<Ctx<'a>, String> {
    let creation = held_creation(host, database)
        .await?
        .ok_or("direct R2 driver must install a verified baseline first")?;
    Ok(Ctx {
        host,
        target: Arc::new(SyncDatabase::of(host, database, creation)?),
        log: None,
    })
}

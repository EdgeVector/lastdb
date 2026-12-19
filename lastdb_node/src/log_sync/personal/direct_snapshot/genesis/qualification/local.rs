//! One disposable DEV writer and a read-only recovery from its confirmed first file.
//! The caller owns the freshly staged home lock and validates the operator's binding.

use super::exchange::fresh_sibling;
use super::{DevGenesisJournal, Host, OwnerProgress, SnapshotScope};
use crate::log_sync::direct_r2::{restore_dev_through, DevRestorePermit};
use crate::profile::endpoints::Environment;
use lastdb_cloud_api::scalar::AccountId;
use mutation_log::DatabaseId;
use std::path::Path;
use zeroize::Zeroizing;

impl DevGenesisJournal {
    pub(crate) async fn sign_local_creation(
        root: &Path,
        relay: &str,
        approved: &str,
    ) -> Result<(), String> {
        let journal = Self::load(&root.join("direct-r2-genesis.json"))?.ok_or("missing genesis")?;
        let host = Host::boot_for_restore(root).await?;
        let signed = journal.sign_creation(root, &host, relay, approved).await;
        host.shutdown_databases().await?;
        signed
    }

    pub(crate) async fn publish_and_recover_local(
        root: &Path,
        relay: &str,
        bucket: &str,
        read_origin: &str,
        approved: &str,
        verify_record: impl std::ops::AsyncFnOnce(&Host) -> Result<(), String>,
    ) -> Result<(), String> {
        let journal = Self::load(&root.join("direct-r2-genesis.json"))?.ok_or("missing genesis")?;
        let writer = Host::boot_for_restore(root).await?;
        let publication = journal
            .run_first(root, &writer, relay, bucket, read_origin, approved)
            .await;
        writer.shutdown_databases().await?;
        if !publication? {
            return Err("first-file visibility was not confirmed on the initial upload".into());
        }
        let seed = Zeroizing::new(writer.keypair.secret_key_bytes());
        drop(writer);
        let goal = OwnerProgress::load(&root.join("direct-r2-progress.json"))?;
        if goal.creation_id != journal.creation_id
            || goal.generation != journal.generation
            || goal.streams.len() != 1
        {
            return Err("unexpected DEV owner progress after publication".into());
        }
        let scope = SnapshotScope::from_seed(&seed);
        let binding = journal.binding(&scope);
        let database =
            DatabaseId::from_hex(binding.database).map_err(|_| "invalid DEV database")?;
        let permit = DevRestorePermit::new(
            Environment::Dev,
            AccountId::try_from(binding.account_id).map_err(|_| "invalid DEV account")?,
            scope.owner(),
            &binding.owner_locator,
            database,
            read_origin,
        )?;
        // The recovery home gets only the identity. Replay must fetch the
        // baseline and first file, then observe the genuine second-file miss.
        let fresh = fresh_sibling(root, &seed)?;
        let _lock = crate::host::lock_home(&fresh)?;
        let recovered = restore_dev_through(&fresh, &seed, &permit, &goal).await?;
        if recovered.base.database != database
            || recovered.base.snapshot_revision != 1
            || recovered.applied_files != 1
            || recovered.requests != 2
            || recovered.base.progress.streams != goal.streams
        {
            return Err("fresh DEV restore did not reach the single writer's first file".into());
        }
        let reader = Host::boot_for_restore(&fresh).await?;
        let checked = verify_record(&reader).await;
        reader.shutdown_databases().await?;
        checked
    }
}

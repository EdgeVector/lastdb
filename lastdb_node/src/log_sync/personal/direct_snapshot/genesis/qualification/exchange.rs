//! Single bounded two-writer exchange and fresh third-device recovery.
use super::{runner_scope, DevGenesisJournal, Host, OwnerProgress, SnapshotScope};
use crate::host::IDENTITY_KEY_FILE;
use crate::log_sync::direct_r2::metrics::{record, Event};
use crate::log_sync::direct_r2::{
    restore_dev_through, DevDriver, DevDriverConfig, DevPaths, DevRestorePermit, DevSchedule,
    DirectWriter,
};
use crate::profile::endpoints::Environment;
use app_identity_crypto::{hex_lower, SigningKey};
use cloud_log_storage::RegisteredStream;
use lastdb_cloud_api::scalar::AccountId;
use mutation_log::DatabaseId;
use std::io::Write as _;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

mod checkpoint;

struct Exchange<'a> {
    advance_snapshot: bool,
    seed: &'a [u8; 32],
    database: &'a str,
    relay: &'a str,
    bucket: &'a str,
    permit: DevRestorePermit,
}

impl DevGenesisJournal {
    pub(crate) async fn exchange_fixture(
        root: &Path,
        advance_snapshot: bool,
        edit: impl AsyncFn(&Host, &str, Option<&str>) -> Result<(), String>,
    ) -> Result<u64, String> {
        // Includes the full runner checks, the approved scope digest, the
        // original miss and the first writer's uninterrupted readback.
        if !Self::qualify_first_file(root).await? {
            return Err("cannot qualify a delayed first-file readback".into());
        }
        let runner = runner_scope(root)?;
        let journal = Self::load(&root.join("direct-r2-genesis.json"))?.ok_or("no baseline")?;
        let first = Host::boot_for_restore(root).await?;
        let result = async {
            let seed = Zeroizing::new(first.keypair.secret_key_bytes());
            let scope = SnapshotScope::from_seed(&seed);
            let binding = journal.binding(&scope);
            let permit = DevRestorePermit::new(
                Environment::Dev,
                AccountId::try_from(binding.account_id).map_err(|_| "invalid fixture account")?,
                scope.owner(),
                &binding.owner_locator,
                DatabaseId::from_hex(binding.database).map_err(|_| "invalid fixture database")?,
                &runner.read_origin,
            )?;
            let run = Exchange {
                advance_snapshot,
                seed: &seed,
                database: binding.database,
                relay: runner.relay,
                bucket: &runner.bucket,
                permit,
            };
            run.exchange(&first, root, &edit).await
        }
        .await;
        first.shutdown_databases().await?;
        result
    }
}

impl Exchange<'_> {
    fn driver(&self, root: &Path) -> Result<DevDriver, String> {
        let paths = DevPaths {
            bundle_journal: root.join("direct-r2-bundle.json"),
            cursor_file: root.join("direct-r2-progress.json"),
            metadata_journal: root.join("direct-r2-metadata.json"),
        };
        let key = crate::host::owned::content_encryption_key(self.seed, self.database)?;
        DevDriver::open(DevDriverConfig {
            database_id: self.database.to_owned(),
            read: self.permit.reader()?,
            write: DirectWriter::for_proof(
                self.relay,
                self.bucket,
                SigningKey::from_bytes(self.seed),
            )?,
            attachment_relay: self.relay.to_owned(),
            paths,
            schedule: DevSchedule::default(),
            signing_key: SigningKey::from_bytes(self.seed),
            content_key: *key,
            owner_verify: None,
            shared: false,
        })
    }

    fn device(&self, host: &Host) -> Result<RegisteredStream, String> {
        if host.owned.default_id() != self.database {
            return Err("different default database on recovery device".into());
        }
        let author =
            crate::database_author::of(&host.home, self.database).ok_or("no DEV author")?;
        let identity = author.identity();
        if identity.signer != SnapshotScope::from_seed(self.seed).owner() {
            return Err("unexpected DEV author".into());
        }
        Ok(RegisteredStream {
            signer: identity.signer.to_hex(),
            stream: identity.stream.to_hex(),
            first_mutation_seq: 1,
            stream_kind: cloud_log_storage::BundleKind::Direct,
        })
    }

    async fn exchange(
        mut self,
        first: &Host,
        root: &Path,
        edit: &impl AsyncFn(&Host, &str, Option<&str>) -> Result<(), String>,
    ) -> Result<u64, String> {
        let mut a = self.driver(root)?;
        let original = self.device(first)?;
        let baseline = a
            .progress()
            .streams
            .get(&original.stream)
            .ok_or("missing first writer position")?
            .clone();
        let second_root = fresh_sibling(root, self.seed)?;
        let initial =
            restore_dev_through(&second_root, self.seed, &self.permit, a.progress()).await?;
        if initial.applied_files != 1 || initial.base.progress.streams != a.progress().streams {
            return Err("second device missed the first file".into());
        }
        initial
            .base
            .progress
            .persist(&second_root.join("direct-r2-progress.json"))?;
        let second = Host::boot_for_restore(&second_root).await?;
        let result = async {
            let mut b = self.driver(&second_root)?;
            let peer = self.device(&second)?;
            if peer.stream == original.stream || b.register_stream(peer.clone()).await?.is_none() {
                return Err("second device did not register a distinct stream".into());
            }
            // B reads A's record, replaces it once and publishes B/1. A
            // consumes B/1 before editing, so the final value is causal.
            edit(&second, "offline direct R2", Some("writer B")).await?;
            record(Event::Edited);
            advance(&mut b, &second).await?;
            advance(&mut a, first).await?;
            let checkpoint = if self.advance_snapshot {
                Some(Box::pin(self.checkpoint(root, first, &a, &b)).await?)
            } else {
                None
            };
            edit(first, "writer B", Some("writer A again")).await?;
            record(Event::Edited);
            advance(&mut a, first).await?;
            advance(&mut b, &second).await?;
            if let Some(latest) = checkpoint {
                if a.latest() != Some(&latest) || b.latest() != Some(&latest) {
                    return Err("writers missed the advanced snapshot on wake".into());
                }
                self.permit.expect_snapshot(latest);
            }
            edit(&second, "writer A again", None).await?;
            edit(first, "writer A again", None).await?;
            let goal = a.progress();
            let final_a = goal.streams.get(&original.stream).ok_or("missing A")?;
            let final_b = goal.streams.get(&peer.stream).ok_or("missing B")?;
            let span = final_a
                .next_mutation_seq
                .checked_sub(baseline.next_mutation_seq)
                .ok_or("mutation regression")?;
            if goal.streams.len() != 2
                || goal.streams != b.progress().streams
                || goal.generation != b.progress().generation
                || goal.creation_id != b.progress().creation_id
                || baseline.next_bundle_index.get() != 2
                || final_a.next_bundle_index.get() != 3
                || final_b.next_bundle_index.get() != 2
                || final_b.next_mutation_seq <= 1
                || span == 0
                || span == baseline.next_mutation_seq - 1
            {
                return Err("expected consecutive files with unequal mutation spans".into());
            }
            self.recover(root, goal, edit).await
        }
        .await;
        second.shutdown_databases().await?;
        result
    }

    async fn recover(
        &self,
        root: &Path,
        goal: &OwnerProgress,
        edit: &impl AsyncFn(&Host, &str, Option<&str>) -> Result<(), String>,
    ) -> Result<u64, String> {
        // Only the synthetic seed goes into the fresh home. The goal is a
        // verifier input and never supplies records or a snapshot.
        let third = fresh_sibling(root, self.seed)?;
        let recovered = restore_dev_through(&third, self.seed, &self.permit, goal).await?;
        let (revision, files) = if self.advance_snapshot {
            (2, 1)
        } else {
            (1, 3)
        };
        if recovered.base.snapshot_revision != revision
            || recovered.applied_files != files
            || recovered.base.progress.streams != goal.streams
            || (self.advance_snapshot && recovered.requests != 3)
        {
            return Err("third-device replay did not converge".into());
        }
        let host = Host::boot_for_restore(&third).await?;
        let checked = async {
            if goal.streams.contains_key(&self.device(&host)?.stream) {
                return Err("third device reused a writer stream".into());
            }
            edit(&host, "writer A again", None).await?;
            Ok(recovered.requests)
        }
        .await;
        host.shutdown_databases().await?;
        checked
    }
}

async fn advance(driver: &mut DevDriver, host: &Host) -> Result<(), String> {
    let step = driver.step(host, true).await?;
    if step.blocked != 0
        || step.clone_conflict
        || step.bundles != 1
        || driver.roster().is_none_or(|r| r.streams.len() != 2)
    {
        return Err("expected exactly one verified device advance".into());
    }
    Ok(())
}

pub(super) fn fresh_sibling(root: &Path, seed: &[u8; 32]) -> Result<PathBuf, String> {
    let scratch = root.parent().ok_or("missing DEV scratch")?;
    let path = scratch.join(format!("device-{}", hex_lower(&rand::random::<[u8; 16]>())));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&path)
        .map_err(|_| "cannot create private fresh home")?;
    std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path.join(IDENTITY_KEY_FILE))
        .and_then(|mut file| file.write_all(seed).and_then(|()| file.sync_all()))
        .map_err(|_| "cannot initialize synthetic owner")?;
    Ok(path)
}

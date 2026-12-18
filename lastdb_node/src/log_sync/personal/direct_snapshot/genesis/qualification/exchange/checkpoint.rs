//! One conditional, non-pruning snapshot advance for the protected owner exchange.
use super::{DevDriver, DevGenesisJournal, DirectWriter, Exchange, Host, Path, SnapshotScope};
use crate::log_sync::direct_r2::{
    capture_owner_snapshot, persist_new, CapturedOwnerSnapshot, DirectRead, Fetch,
};
use crate::log_sync::personal::direct_snapshot::genesis::{final_id, GenesisUpload, GENESIS_LIMIT};
use crate::log_sync::personal::direct_snapshot::{db_key, SelectedSnapshot};
use app_identity_crypto::{hex_lower, SigningKey};
use relay_protocol::r2_sync::{
    open_object, LatestSnapshot, ObjectKey, OwnedDatabase, WriteCondition, WriteTarget,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

#[derive(serde::Serialize)]
struct Plan {
    uploads: Vec<(GenesisUpload, WriteCondition)>,
}

impl Plan {
    fn push(
        &mut self,
        owner: &str,
        target: WriteTarget,
        condition: WriteCondition,
        object: (ObjectKey, Vec<u8>),
    ) -> Result<(), String> {
        condition.validate(&target)?;
        if target.key(owner)? != object.0 {
            return Err("wrong checkpoint object path".into());
        }
        let packet = GenesisUpload {
            target,
            upload_id: hex_lower(&rand::random::<[u8; 32]>()),
            blob_id: hex_lower(&Sha256::digest(&object.1)),
            sealed: object.1,
        };
        self.uploads.push((packet, condition));
        Ok(())
    }

    async fn publish(
        &self,
        root: &Path,
        writer: &DirectWriter,
        reader: &DirectRead,
    ) -> Result<(), String> {
        // Keep all IDs, bytes and the original precondition for reconciliation.
        // An interrupted attempt can never count as immediate visibility.
        let journal = root.join("direct-r2-checkpoint.json");
        let nonce = hex_lower(&rand::random::<[u8; 32]>());
        if !persist_new(&journal, &nonce, self)? {
            return Err("prior checkpoint attempt requires reconciliation".into());
        }
        for (packet, condition) in &self.uploads {
            let key = packet.target.key(writer.owner_locator())?;
            let receipt = writer
                .put_exact(
                    packet.target.clone(),
                    condition.clone(),
                    &packet.upload_id,
                    &packet.sealed,
                )
                .await?
                .into_receipt()?;
            let Fetch::Found(held) = reader.get(&key, packet.sealed.len()).await? else {
                return Err("checkpoint dependency missing after publication".into());
            };
            if held.bytes != packet.sealed || held.etag.as_ref() != Some(&receipt.etag) {
                return Err("checkpoint readback differs from confirmed object".into());
            }
        }
        Ok(())
    }
}

impl Exchange<'_> {
    async fn stage_files(
        &self,
        reader: &DirectRead,
        scope: &SnapshotScope<'_>,
        cut: &CapturedOwnerSnapshot,
        genesis: &DevGenesisJournal,
    ) -> Result<Plan, String> {
        let manifest = cut.manifest();
        let generation = &manifest.generation;
        let key = db_key(self.seed, self.database)?;
        let mut plan = Plan {
            uploads: Vec::new(),
        };
        let mut seen = BTreeSet::new();
        for file in &manifest.files {
            let object = scope.prepare_file(self.database, generation, cut.cut(), file)?;
            if !seen.insert(object.0.as_str().to_owned()) {
                continue;
            }
            // Digest-derived keys can recur across cuts with different seal nonces.
            // Authenticate the old plaintext instead of overwriting its ciphertext.
            let file_id = final_id(&object.0)?;
            let known = genesis.uploads.iter().find(|upload| {
                matches!(
                    &upload.target,
                    WriteTarget::SnapshotFile { file_id: id, .. } if id == &file_id
                )
            });
            if let Some(original) = known {
                let Fetch::Found(held) = reader.get(&object.0, object.1.len()).await? else {
                    return Err("confirmed genesis file disappeared".into());
                };
                if held.bytes != original.sealed {
                    return Err("confirmed genesis file changed".into());
                }
                let plain = open_object(&object.0, &key, &held.bytes)
                    .map_err(|_| "cannot authenticate reused checkpoint file")?;
                if plain.len() as u64 != file.bytes
                    || hex_lower(&Sha256::digest(&plain)) != file.blob_id
                {
                    return Err("occupied checkpoint file differs from native cut".into());
                }
                continue;
            }
            let target = WriteTarget::SnapshotFile {
                database_id: self.database.to_owned(),
                generation: generation.clone(),
                file_id,
            };
            plan.push(&scope.locator, target, WriteCondition::CreateOnly, object)?;
        }
        Ok(plan)
    }

    async fn baseline(
        &self,
        root: &Path,
        reader: &DirectRead,
        owned: &OwnedDatabase,
        a: &DevDriver,
        b: &DevDriver,
    ) -> Result<(SelectedSnapshot, DevGenesisJournal), String> {
        let scope = SnapshotScope::from_seed(self.seed);
        let prior = scope
            .select(reader, owned, a.latest())
            .await?
            .ok_or("checkpoint needs the initial snapshot")?;
        let genesis = DevGenesisJournal::load(&root.join("direct-r2-genesis.json"))?
            .ok_or("missing checkpoint baseline")?;
        let pointer = genesis
            .uploads
            .iter()
            .find(|item| matches!(item.target, WriteTarget::Latest { .. }))
            .ok_or("no staged genesis pointer")?;
        let key = db_key(self.seed, self.database)?;
        let path = ObjectKey::latest(&scope.locator, self.database)?;
        let staged: LatestSnapshot = scope.read_metadata(&path, &key, &pointer.sealed)?;
        if prior.latest != staged
            || prior.latest.revision != 1
            || a.latest() != Some(&staged)
            || b.latest() != Some(&staged)
            || a.roster() != Some(&prior.roster)
            || b.roster() != Some(&prior.roster)
            || prior.roster.streams.len() != 2
            || a.progress().streams != b.progress().streams
            || prior
                .manifest
                .cursors
                .iter()
                .any(|c| c.last_entry_id.is_some())
        {
            return Err("checkpoint lacks an agreed genesis and two-writer cut".into());
        }
        Ok((prior, genesis))
    }

    pub(super) async fn checkpoint(
        &self,
        root: &Path,
        host: &Host,
        a: &DevDriver,
        b: &DevDriver,
    ) -> Result<LatestSnapshot, String> {
        let reader = self.permit.reader()?;
        let scope = SnapshotScope::from_seed(self.seed);
        let owned = OwnedDatabase {
            database_id: self.database.to_owned(),
            creation_id: a.progress().creation_id.clone(),
        };
        let (prior, genesis) = self.baseline(root, &reader, &owned, a, b).await?;
        let etag = prior
            .latest_etag
            .clone()
            .ok_or("missing initial pointer ETag")?;
        let condition = WriteCondition::MatchEtag { etag };
        let target = WriteTarget::Latest {
            database_id: self.database.to_owned(),
        };
        condition.validate(&target)?;
        let cut = capture_owner_snapshot(
            host,
            self.database,
            &prior.roster,
            &root.join("direct-r2-progress.json"),
            &root.join("direct-r2-bundle.json"),
            2,
        )
        .await?
        .ok_or("DEV snapshot is not at a complete file boundary")?;
        let manifest = cut.manifest();
        let total = manifest
            .files
            .iter()
            .map(|f| f.bytes)
            .try_fold(0_u64, u64::checked_add);
        if manifest.files.len() > 32
            || total.is_none_or(|n| n > GENESIS_LIMIT as u64)
            || manifest.cursors.len() != 2
            || manifest.cursors.iter().any(|cursor| {
                cursor.next_bundle_index.get() != 2
                    || a.progress().streams.get(&cursor.stream) != Some(cursor)
            })
        {
            return Err("expected a bounded cut after exactly A/1 and B/1".into());
        }
        // The pinned predecessor is genesis. Never assert ancestry for a nonempty cut.
        let objects = scope.prepare(&owned, &cut, &prior.roster, Some(&prior), |_, _, _| false)?;
        let mut plan = self.stage_files(&reader, &scope, &cut, &genesis).await?;
        let manifest_target = WriteTarget::Manifest {
            database_id: self.database.to_owned(),
            generation: manifest.generation.clone(),
            manifest_id: final_id(&objects.manifest_object.0)?,
        };
        plan.push(
            &scope.locator,
            manifest_target,
            WriteCondition::CreateOnly,
            objects.manifest_object,
        )?;
        let key = db_key(self.seed, self.database)?;
        let expected: LatestSnapshot =
            scope.read_metadata(&objects.latest_object.0, &key, &objects.latest_object.1)?;
        plan.push(&scope.locator, target, condition, objects.latest_object)?;
        let signing_key = SigningKey::from_bytes(self.seed);
        let writer = DirectWriter::new(self.relay, self.bucket, signing_key)?;
        plan.publish(root, &writer, &reader).await?;
        let selected = scope
            .select(&reader, &owned, Some(&prior.latest))
            .await?
            .ok_or("advanced snapshot missing")?;
        if selected.latest != expected
            || selected.manifest != *manifest
            || selected.roster != prior.roster
        {
            return Err("advanced snapshot selection differs from the native cut".into());
        }
        Ok(expected)
    }
}

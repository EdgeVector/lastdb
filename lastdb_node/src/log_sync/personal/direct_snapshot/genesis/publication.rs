//! Ordered publication for one bounded, disposable native snapshot.
use super::{hex_lower, DevGenesisJournal, GenesisUpload, ObjectKey};
use crate::log_sync::direct_r2::{persist_new, DirectRead, DirectWriter, Fetch};
use relay_protocol::r2_sync::directory::{
    stream_tag, AnnouncementKind, Directory, DIRECTORY_LIMIT,
};
use relay_protocol::r2_sync::{WriteCondition, WriteTarget};
use sha2::{Digest, Sha256};
use std::path::Path;

impl DevGenesisJournal {
    /// Confirm one upload at a time: files, manifest, streams, latest, then inventory.
    /// A failure preserves all ID/byte pairs so the next run can reconcile exactly.
    ///
    /// # Errors
    /// Refuses inconsistent scope, order, or bytes, and stops at the first unsettled lease.
    pub async fn publish(&self, writer: &DirectWriter) -> Result<(), String> {
        self.validate_uploads(writer)?;
        self.publish_ordered(writer, None, false).await
    }

    /// Before serving writes, confirm every dependency through the actual read
    /// origin. A restart submits the same journal, including each upload ID.
    pub(in crate::log_sync) async fn publish_owner(
        &self,
        writer: &DirectWriter,
        reader: &DirectRead,
    ) -> Result<(), String> {
        self.validate_uploads(writer)?;
        self.publish_ordered(writer, Some(reader), true).await
    }

    // A restart can reconcile an earlier confirmation, but cannot demonstrate
    // first-poll visibility. Persist that distinction before the first PUT.
    pub(super) async fn qualify_snapshot(
        &self,
        root: &Path,
        writer: &DirectWriter,
        reader: &DirectRead,
    ) -> Result<bool, String> {
        self.validate_uploads(writer)?;
        let latest = ObjectKey::latest(&self.owner, &self.database_id)?;
        let pointer = &self.uploads[self.uploads.len() - 2];
        let marker = root.join("direct-r2-snapshot-attempt.json");
        let journal = serde_json::to_vec(self).map_err(|_| "cannot encode snapshot journal")?;
        let digest = hex_lower(&Sha256::digest(journal));
        let fresh = match reader.get(&latest, pointer.sealed.len()).await? {
            Fetch::Missing => persist_new(&marker, &pointer.upload_id, &digest)?,
            Fetch::Found(held) if held.bytes == pointer.sealed => false,
            Fetch::Found(_) => return Err("another snapshot occupies the DEV pointer".into()),
        };
        let expected = serde_json::to_vec(&digest).map_err(|_| "invalid snapshot marker")?;
        if std::fs::read(marker).map_err(|_| "missing initial pointer miss")? != expected {
            return Err("snapshot attempt differs from the staged journal".into());
        }
        self.publish_ordered(writer, Some(reader), false).await?;
        Ok(fresh)
    }

    fn validate_uploads(&self, writer: &DirectWriter) -> Result<(), String> {
        if writer.owner_locator() != self.owner || !(5..=36).contains(&self.uploads.len()) {
            return Err("direct R2 genesis journal has an inconsistent owner or count".into());
        }
        let cutoff = self.uploads.len() - 4;
        for (index, upload) in self.uploads.iter().enumerate() {
            let in_scope = match (&upload.target, index.checked_sub(cutoff)) {
                (WriteTarget::SnapshotFile { generation, .. }, None)
                | (WriteTarget::Manifest { generation, .. }, Some(0)) => {
                    generation == &self.generation
                }
                (WriteTarget::Streams { .. }, Some(1))
                | (WriteTarget::Latest { .. }, Some(2))
                | (WriteTarget::Inventory, Some(3)) => true,
                _ => false,
            };
            if !in_scope
                || upload
                    .target
                    .database_id()
                    .is_some_and(|id| id != self.database_id)
                || !relay_protocol::is_hex64(&upload.upload_id)
                || upload.sealed.is_empty()
                || hex_lower(&Sha256::digest(&upload.sealed)) != upload.blob_id
            {
                return Err("direct R2 genesis journal failed validation".into());
            }
            upload.target.key(&self.owner)?;
        }
        Ok(())
    }

    async fn publish_ordered(
        &self,
        writer: &DirectWriter,
        reader: Option<&DirectRead>,
        service_directory: bool,
    ) -> Result<(), String> {
        for upload in &self.uploads {
            if service_directory && upload.target.is_mutable() {
                self.announce(writer, reader.ok_or("missing directory reader")?, upload)
                    .await?;
                continue;
            }
            writer
                .put_exact(
                    upload.target.clone(),
                    WriteCondition::CreateOnly,
                    &upload.upload_id,
                    &upload.sealed,
                )
                .await?
                .into_receipt()?;
            // In qualification, a lease receipt alone cannot establish that
            // readers can fetch this dependency before the next publication.
            if let Some(reader) = reader {
                let key = upload.target.key(&self.owner)?;
                match reader.get(&key, upload.sealed.len()).await? {
                    Fetch::Found(held) if held.bytes == upload.sealed => {}
                    Fetch::Found(_) => return Err("DEV snapshot ciphertext mismatch".into()),
                    Fetch::Missing => return Err("DEV snapshot object not yet visible".into()),
                }
            }
        }
        Ok(())
    }

    // A new database emits a single writer enrollment and a completed snapshot.
    // The service is the only component allowed to replace the discovery files.
    async fn announce(
        &self,
        writer: &DirectWriter,
        reader: &DirectRead,
        upload: &GenesisUpload,
    ) -> Result<(), String> {
        let kind = match &upload.target {
            WriteTarget::Streams { .. } => AnnouncementKind::Register {
                stream_tag: stream_tag(
                    self.initial_stream
                        .as_deref()
                        .ok_or("missing initial stream")?,
                )?,
            },
            WriteTarget::Latest { .. } => {
                let manifest = &self.uploads[self.uploads.len() - 4];
                let WriteTarget::Manifest {
                    manifest_id,
                    generation,
                    ..
                } = &manifest.target
                else {
                    return Err("missing published manifest".into());
                };
                AnnouncementKind::Snapshot {
                    generation: generation.clone(),
                    manifest_id: manifest_id.clone(),
                    manifest_sha256: manifest.blob_id.clone(),
                    manifest_bytes: manifest.sealed.len() as u64,
                    revision: 1,
                }
            }
            WriteTarget::Inventory => AnnouncementKind::Inventory,
            _ => return Err("unexpected discovery event".into()),
        };
        writer
            .announce(&self.database_id, kind.clone(), &upload.sealed)
            .await?;
        let key = upload.target.key(&self.owner)?;
        let Fetch::Found(held) = reader.get(&key, DIRECTORY_LIMIT).await? else {
            return Err("service discovery index not visible".into());
        };
        let index = Directory::parse(&held.bytes)?;
        if !index
            .entries
            .iter()
            .any(|item| item.kind == kind && item.event_id == upload.blob_id)
        {
            return Err("announcement missing from service discovery index".into());
        }
        Ok(())
    }
}

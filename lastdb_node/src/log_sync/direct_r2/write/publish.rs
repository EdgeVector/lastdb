//! Signed announcements: the owner inventory and the sealed discovery facts.

use app_identity_crypto::hex_lower;
use cloud_log_storage::{
    directory::AnnouncementKind, CloudLogAnswer, WriteCondition, WriteTarget, CLOUD_LOG_PUT_PATH,
};
use sha2::{Digest, Sha256};

use super::DirectWriter;

impl DirectWriter {
    /// Submit a signed inventory announcement. The service checks its revision
    /// and conditionally replaces the owner discovery directory.
    pub(in crate::log_sync::direct_r2) async fn publish_inventory(
        &self,
        announcement: &cloud_log_storage::directory::Announcement,
    ) -> Result<(), String> {
        if !matches!(announcement.kind, AnnouncementKind::Inventory { .. })
            || announcement.owner_locator != self.owner_locator
            || announcement.database_id != self.owner_locator
        {
            return Err("direct R2 inventory announcement belongs to another scope".into());
        }
        announcement.validate(&self.owner_locator)?;
        let sealed = announcement.evidence()?;
        match self
            .call(CLOUD_LOG_PUT_PATH, &self.owner_locator, announcement)
            .await?
        {
            CloudLogAnswer::Committed { receipt }
                if receipt.bytes == sealed.len() as u64
                    && receipt.blob_id == announcement.event_id
                    && !receipt.etag.is_empty() =>
            {
                Ok(())
            }
            CloudLogAnswer::Committed { .. } => {
                Err("direct R2 receipt does not match the staged inventory".into())
            }
            CloudLogAnswer::Upload { .. } | CloudLogAnswer::BundleConflict => {
                Err("direct R2 service did not confirm the inventory announcement".into())
            }
        }
    }

    /// Upload one sealed discovery fact as immutable evidence.
    pub(in crate::log_sync) async fn publish_fact(
        &self,
        database: &str,
        kind: AnnouncementKind,
        sealed: &[u8],
    ) -> Result<(), String> {
        self.publish_fact_with_grant(database, kind, sealed, None)
            .await
    }

    /// Upload sealed discovery evidence, optionally carrying a plaintext grant index.
    pub(in crate::log_sync) async fn publish_fact_with_grant(
        &self,
        database: &str,
        kind: AnnouncementKind,
        sealed: &[u8],
        grant_registration: Option<cloud_log_storage::GrantRegistration>,
    ) -> Result<(), String> {
        let target = WriteTarget::Evidence {
            database_id: database.to_owned(),
            event_id: hex_lower(&Sha256::digest(sealed)),
            fact: kind,
        };
        self.put_evidence(target, sealed, grant_registration, None)
            .await
    }

    /// Name a newer snapshot. `drops` is the count of drops that the publisher saw before it
    /// sent the files. The service refuses the snapshot when a drop came since.
    pub(in crate::log_sync) async fn publish_snapshot_fact(
        &self,
        database: &str,
        kind: AnnouncementKind,
        sealed: &[u8],
        drops: Option<u64>,
    ) -> Result<(), String> {
        let target = WriteTarget::Evidence {
            database_id: database.to_owned(),
            event_id: hex_lower(&Sha256::digest(sealed)),
            fact: kind,
        };
        self.put_evidence(target, sealed, None, drops).await
    }

    async fn put_evidence(
        &self,
        target: WriteTarget,
        sealed: &[u8],
        grant_registration: Option<cloud_log_storage::GrantRegistration>,
        drops: Option<u64>,
    ) -> Result<(), String> {
        let event_id = hex_lower(&Sha256::digest(sealed));
        self.put_exact_with_grant(
            target,
            WriteCondition::CreateOnly,
            &event_id,
            sealed,
            grant_registration,
            drops,
        )
        .await?
        .into_receipt()?;
        Ok(())
    }
}

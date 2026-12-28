//! Discover and advance the signed multi-database owner inventory.
//! The client submits signed announcements; the service owns the directory.

use std::path::Path;

use app_identity_crypto::{hex_lower, SigningKey};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cloud_log_storage::{
    directory::{Announcement, AnnouncementKind},
    ObjectKey, OwnedDatabase, OwnerInventory,
};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::outbox::{persist_new, sync_parent};
use super::{lookup, paths, DirectRead, DirectWriter};
use crate::host::Host;
use crate::log_sync::personal::direct_snapshot::SnapshotScope;

const ATTEMPTS: usize = 4;
const JOURNAL_LIMIT: u64 = 128 * 1024;

struct Publication<'a> {
    seed: &'a [u8; 32],
    scope: SnapshotScope<'a>,
    reader: &'a DirectRead,
    writer: &'a DirectWriter,
    journal: std::path::PathBuf,
}

/// Ensure `owned` appears in the published inventory, advancing its revision when needed.
/// An interrupted announcement is replayed with the same bytes before any new one is prepared.
///
/// # Errors
/// Refuses a mismatched owner or creation, an unsettled write, or repeated conflicts.
pub(super) async fn ensure_listed(
    host: &Host,
    reader: &DirectRead,
    writer: &DirectWriter,
    owned: &OwnedDatabase,
) -> Result<OwnerInventory, String> {
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    if cloud_log_storage::owner_locator(&seed) != writer.owner_locator() {
        return Err("direct R2 inventory path belongs to another owner".into());
    }
    let publication = Publication {
        seed: &seed,
        scope: SnapshotScope::from_seed(&seed),
        reader,
        writer,
        journal: paths::inventory_journal(&host.home),
    };
    // All databases of the home share this list and its journal. One at a time changes it.
    static LISTING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _listing = LISTING.lock().await;
    for _ in 0..ATTEMPTS {
        if let Some(pending) = publication.load()? {
            publication.settle(&pending).await?;
        }
        let mut inventory = publication.current().await?.unwrap_or(OwnerInventory {
            revision: 0,
            databases: Vec::new(),
        });
        if let Some(row) = inventory
            .databases
            .iter()
            .find(|row| row.database_id == owned.database_id)
        {
            if row.creation_id != owned.creation_id {
                return Err("direct R2 inventory lists another creation for this database".into());
            }
            return Ok(inventory);
        }
        inventory.revision = inventory
            .revision
            .checked_add(1)
            .ok_or("direct R2 inventory revision exhausted")?;
        inventory.databases.push(owned.clone());
        let pending = publication.stage(&inventory)?;
        publication.settle(&pending).await?;
    }
    Err("direct R2 inventory kept changing; pending enrollment can be retried".into())
}

impl Publication<'_> {
    async fn current(&self) -> Result<Option<OwnerInventory>, String> {
        let inventory = self.scope.discover(self.reader).await?;
        if inventory.is_some() && !self.scope.uses_directory() {
            return Err("Direct Sync inventory requires a service directory".into());
        }
        Ok(inventory)
    }

    fn stage(&self, inventory: &OwnerInventory) -> Result<Announcement, String> {
        let (path, sealed) = self.scope.prepare_inventory(inventory)?;
        let locator = self.writer.owner_locator();
        if path != ObjectKey::owner_inventory(locator)? {
            return Err("direct R2 inventory path belongs to another owner".into());
        }
        let digest = hex_lower(&Sha256::digest(&sealed));
        let announcement = Announcement {
            owner_locator: locator.to_owned(),
            prefix: None,
            database_id: locator.to_owned(),
            event_id: digest.clone(),
            kind: AnnouncementKind::Inventory {
                revision: inventory.revision,
                inventory_sha256: digest,
                inventory_bytes: sealed.len() as u64,
            },
            sealed: STANDARD.encode(sealed),
        };
        announcement.validate(locator)?;
        if !persist_new(&self.journal, &announcement.event_id, &announcement)? {
            return Err("direct R2 inventory announcement appeared concurrently".into());
        }
        Ok(announcement)
    }

    fn load(&self) -> Result<Option<Announcement>, String> {
        let Some(raw) = crate::offline_home::read_private_named(
            &self.journal,
            JOURNAL_LIMIT,
            "cannot verify private direct R2 inventory journal",
            "oversized direct R2 inventory journal",
        )?
        else {
            return Ok(None);
        };
        let announcement: Announcement =
            serde_json::from_slice(&raw).map_err(|_| "invalid direct R2 inventory journal")?;
        self.pending_inventory(&announcement)?;
        Ok(Some(announcement))
    }

    fn pending_inventory(&self, announcement: &Announcement) -> Result<OwnerInventory, String> {
        let locator = self.writer.owner_locator();
        let path = announcement.validate(locator)?;
        let AnnouncementKind::Inventory {
            revision,
            inventory_sha256,
            inventory_bytes,
        } = &announcement.kind
        else {
            return Err("direct R2 inventory journal contains another announcement".into());
        };
        if announcement.owner_locator != locator
            || announcement.database_id != locator
            || path != ObjectKey::owner_inventory(locator)?
        {
            return Err("direct R2 inventory journal belongs to another owner".into());
        }
        let sealed = announcement.evidence()?;
        cloud_log_storage::InventoryPointer {
            revision: *revision,
            inventory_sha256: inventory_sha256.clone(),
            inventory_bytes: *inventory_bytes,
        }
        .verify_bytes(&sealed)?;
        let owner = SigningKey::from_bytes(self.seed).verifying_key();
        let inventory = lookup::inventory(&sealed, &path, self.seed, &owner)?;
        if inventory.revision != *revision {
            return Err("direct R2 inventory journal has another signed revision".into());
        }
        Ok(inventory)
    }

    /// The service accepts only the revision immediately after its current one.
    /// Once that revision is visible, the staged announcement is either published
    /// or superseded. The next read merges into the verified current inventory.
    async fn settle(&self, announcement: &Announcement) -> Result<(), String> {
        let pending = self.pending_inventory(announcement)?;
        if self.reached(pending.revision).await? {
            return self.retire(announcement);
        }
        match self.writer.publish_inventory(announcement).await {
            Ok(()) => {
                if !self.reached(pending.revision).await? {
                    return Err(
                        "direct R2 inventory publication is not yet visible; retry the same announcement"
                            .into(),
                    );
                }
                self.retire(announcement)
            }
            Err(error) => {
                if matches!(self.reached(pending.revision).await, Ok(true)) {
                    self.retire(announcement)
                } else {
                    Err(error.into())
                }
            }
        }
    }

    async fn reached(&self, revision: u64) -> Result<bool, String> {
        Ok(self
            .current()
            .await?
            .is_some_and(|current| current.revision >= revision))
    }

    fn retire(&self, announcement: &Announcement) -> Result<(), String> {
        let current = self
            .load()?
            .ok_or("direct R2 inventory journal is missing after publication")?;
        if &current != announcement {
            return Err("direct R2 inventory journal changed; preserved".into());
        }
        remove(&self.journal)
    }
}

fn remove(path: &Path) -> Result<(), String> {
    std::fs::remove_file(path).map_err(|_| "cannot retire settled direct R2 inventory journal")?;
    sync_parent(path).map_err(|_| "cannot sync direct R2 inventory journal directory".into())
}

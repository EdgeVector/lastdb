//! Discover and CAS-replace the signed multi-database owner inventory.

use cloud_log_storage::{OwnedDatabase, OwnerInventory, WriteCondition, WriteTarget};
use zeroize::Zeroizing;

use super::paths;
use super::{DirectRead, DirectWriter, Fetch, MetadataIntent};
use crate::host::Host;
use crate::log_sync::personal::direct_snapshot::SnapshotScope;
use cloud_log_storage::ObjectKey;

/// Ensure `owned` appears in the published inventory, CAS-replacing when needed.
///
/// # Errors
/// Refuses a mismatched owner, an unsettled prior write, or a failed CAS.
pub(super) async fn ensure_listed(
    host: &Host,
    reader: &DirectRead,
    writer: &DirectWriter,
    owned: &OwnedDatabase,
) -> Result<OwnerInventory, String> {
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    let scope = SnapshotScope::from_seed(&seed);
    let journal = paths::inventory_journal(&host.home);
    if let Some(pending) = MetadataIntent::load(&journal)? {
        pending.publish(&journal, writer).await?;
    }
    let current = scope.discover(reader).await?;
    let (inventory, condition) = match current {
        Some(held)
            if held
                .databases
                .iter()
                .any(|row| row.database_id == owned.database_id) =>
        {
            if held.databases.iter().any(|row| {
                row.database_id == owned.database_id && row.creation_id != owned.creation_id
            }) {
                return Err("direct R2 inventory lists another creation for this database".into());
            }
            return Ok(held);
        }
        Some(mut held) => {
            let etag = inventory_etag(reader, writer.owner_locator()).await?;
            held.revision = held
                .revision
                .checked_add(1)
                .ok_or("direct R2 inventory revision exhausted")?;
            held.databases.push(owned.clone());
            held.validate()?;
            (
                held,
                WriteCondition::MatchEtag {
                    etag: etag.ok_or("direct R2 inventory has no ETag for replacement")?,
                },
            )
        }
        None => (
            OwnerInventory {
                revision: 1,
                databases: vec![owned.clone()],
            },
            WriteCondition::CreateOnly,
        ),
    };
    publish(&scope, writer, &journal, &inventory, condition).await?;
    Ok(inventory)
}

/// Publish the first inventory after a database's genesis snapshot facts.
pub(in crate::log_sync) async fn publish_initial(
    host: &Host,
    writer: &DirectWriter,
    owned: &OwnedDatabase,
) -> Result<(), String> {
    let seed = Zeroizing::new(host.keypair.secret_key_bytes());
    let scope = SnapshotScope::from_seed(&seed);
    let journal = paths::inventory_journal(&host.home);
    if MetadataIntent::load(&journal)?.is_some() {
        return Err("direct R2 inventory write is already pending".into());
    }
    let inventory = OwnerInventory {
        revision: 1,
        databases: vec![owned.clone()],
    };
    publish(
        &scope,
        writer,
        &journal,
        &inventory,
        WriteCondition::CreateOnly,
    )
    .await
}

async fn publish(
    scope: &SnapshotScope<'_>,
    writer: &DirectWriter,
    journal: &std::path::Path,
    inventory: &OwnerInventory,
    condition: WriteCondition,
) -> Result<(), String> {
    let (path, sealed) = scope.prepare_inventory(inventory)?;
    if path != ObjectKey::owner_inventory(writer.owner_locator())? {
        return Err("direct R2 inventory path belongs to another owner".into());
    }
    let intent = MetadataIntent::stage(journal, WriteTarget::Inventory, condition, &sealed)?;
    intent.publish(journal, writer).await?;
    Ok(())
}

async fn inventory_etag(reader: &DirectRead, locator: &str) -> Result<Option<String>, String> {
    let path = ObjectKey::owner_inventory(locator)?;
    match reader
        .get(&path, relay_protocol::MANIFEST_LIMIT as usize)
        .await?
    {
        Fetch::Found(raw) => Ok(raw.etag),
        Fetch::Missing => Ok(None),
    }
}

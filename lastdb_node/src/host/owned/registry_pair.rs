//! Registry rows sealed by device pairing and installed on the new device.

use std::path::Path;

use disk_format::dto_home::{DatabaseRegistryFile, RegistryEntryFile};

use super::registry::{self, RegistryFile};
use super::{Entry, ReadKey};

/// The registry `pairing` seals into a mailbox object.
pub(crate) fn wire_for_pairing(
    home: &Path,
    node_seed: &[u8; 32],
) -> Result<DatabaseRegistryFile, String> {
    let file = registry::load(home, node_seed)?;
    Ok(DatabaseRegistryFile {
        format: file.format,
        default_id: file.default_id,
        databases: file.databases.into_iter().map(entry_wire).collect(),
    })
}

/// Validate the registry a pairing import opened without writing to disk.
pub(crate) fn validate_pairing_registry(
    node_seed: &[u8; 32],
    wire: &DatabaseRegistryFile,
) -> Result<(), String> {
    let file = registry_file_from_wire(wire.clone());
    registry::check(file, &crate::personal_identity::database_id(node_seed)).map(|_| ())
}

/// Replace the registry with the list a pairing import opened, and add the databases of
/// `restored` that the owner made since.
pub(crate) fn install_pairing_registry(
    home: &Path,
    node_seed: &[u8; 32],
    wire: DatabaseRegistryFile,
    restored: &[String],
) -> Result<(), String> {
    let mut file = registry_file_from_wire(wire);
    for id in restored {
        if file.databases.iter().all(|row| &row.id != id) {
            file.databases.push(Entry {
                id: id.clone(),
                name: None,
                read_key: ReadKey::Derived,
                relay: None,
            });
        }
    }
    let checked = registry::check(file, &crate::personal_identity::database_id(node_seed))?;
    registry::write(home, &checked).map_err(|error| error.to_string())
}

fn registry_file_from_wire(wire: DatabaseRegistryFile) -> RegistryFile {
    RegistryFile {
        format: wire.format,
        default_id: wire.default_id,
        databases: wire.databases.into_iter().map(entry_from_wire).collect(),
    }
}

fn entry_wire(row: Entry) -> RegistryEntryFile {
    RegistryEntryFile {
        id: row.id,
        name: row.name,
        read_key: row.read_key,
        relay: row.relay,
    }
}

const POPULATED: &str = "pairing import refuses a home that already holds data; use a fresh home";

/// A pairing commit may replace only a home whose registry is the untouched
/// personal database and whose store holds none of the caller's records.
pub(crate) fn refuse_populated(home: &Path) -> Result<(), String> {
    let Some(file) = registry::read(home)? else {
        return Ok(());
    };
    let fresh = file.databases.len() == 1
        && file.databases[0].id == file.default_id
        && file.databases[0].name.as_deref() == Some("personal")
        && matches!(file.databases[0].read_key, ReadKey::Derived);
    if !fresh {
        return Err(POPULATED.into());
    }
    let data = home
        .join(disk_format::layout::DATABASES_DIR)
        .join(&file.default_id)
        .join(disk_format::layout::DATABASE_DATA_DIR);
    if !data
        .join(fold_db::storage::disk_pack::LAYOUT_FILE)
        .is_file()
    {
        return Ok(());
    }
    let seed =
        crate::offline_home::read_home_identity_seed(home)?.ok_or_else(|| POPULATED.to_string())?;
    let key = super::content_keys(&seed, &file.default_id)?.encryption_key();
    if fold_db::storage::disk_pack::path_holds_user_data(&data, &key)
        .map_err(|error| format!("pairing import cannot read the home: {error}"))?
    {
        return Err(POPULATED.into());
    }
    Ok(())
}

fn entry_from_wire(row: RegistryEntryFile) -> Entry {
    Entry {
        id: row.id,
        name: row.name,
        read_key: row.read_key,
        relay: row.relay,
    }
}

//! Registry rows sealed by device pairing and installed on the new device.

use std::path::Path;

use disk_format::dto_home::{DatabaseRegistryFile, RegistryEntryFile};

use super::registry::{self, RegistryFile};
use super::Entry;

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

/// Replace the registry with the list a pairing import opened.
pub(crate) fn install_pairing_registry(
    home: &Path,
    node_seed: &[u8; 32],
    wire: DatabaseRegistryFile,
) -> Result<(), String> {
    let file = RegistryFile {
        format: wire.format,
        default_id: wire.default_id,
        databases: wire.databases.into_iter().map(entry_from_wire).collect(),
    };
    let checked = registry::check(file, &crate::personal_identity::database_id(node_seed))?;
    registry::write(home, &checked).map_err(|error| error.to_string())
}

fn entry_wire(row: Entry) -> RegistryEntryFile {
    RegistryEntryFile {
        id: row.id,
        name: row.name,
        read_key: row.read_key,
        spec: None,
        relay: row.relay,
    }
}

fn entry_from_wire(row: RegistryEntryFile) -> Entry {
    Entry {
        id: row.id,
        name: row.name,
        read_key: row.read_key,
        relay: row.relay,
    }
}

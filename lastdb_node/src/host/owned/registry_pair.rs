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

/// A pairing commit may replace only a home whose registry is the untouched
/// personal database and whose store has no runs.
pub(crate) fn refuse_populated(home: &Path) -> Result<(), String> {
    let Some(file) = registry::read(home)? else {
        return Ok(());
    };
    let disposable = file.databases.len() == 1
        && file.databases[0].id == file.default_id
        && file.databases[0].name.as_deref() == Some("personal")
        && matches!(file.databases[0].read_key, ReadKey::Derived)
        && !store_has_records(home, &file.default_id);
    if disposable {
        Ok(())
    } else {
        Err("pairing import refuses a home that already holds data; use a fresh home".into())
    }
}

fn store_has_records(home: &Path, id: &str) -> bool {
    let data = home
        .join(disk_format::layout::DATABASES_DIR)
        .join(id)
        .join(disk_format::layout::DATABASE_DATA_DIR);
    dir_has_file(&data.join("disk-run").join("runs"))
        || dir_has_file(&data.join("disk-cas").join("runs"))
        || dir_has_file(&data.join("disk-run").join("accepted-files"))
        || data.join("local-file-refs.enc").is_file()
}

fn dir_has_file(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            entry
                .file_type()
                .is_ok_and(|kind| kind.is_file() && !kind.is_symlink())
        })
    })
}

fn entry_from_wire(row: RegistryEntryFile) -> Entry {
    Entry {
        id: row.id,
        name: row.name,
        read_key: row.read_key,
        relay: row.relay,
    }
}

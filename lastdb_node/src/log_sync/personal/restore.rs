//! The staged home of a restore: what it must not hold yet, and its open databases.

use std::path::Path;
use std::sync::Arc;

use crate::host::databases::{self, Database};
use crate::host::Host;

/// Refuse a home that holds a registry or a store: a restore goes into a home that holds only
/// the identity key.
pub(super) fn require_fresh(home: &Path) -> Result<(), String> {
    let databases = home.join(disk_format::layout::DATABASES_DIR);
    let held = match std::fs::read_dir(&databases) {
        Ok(entries) => {
            databases.join(disk_format::layout::REGISTRY_FILE).exists()
                || entries.flatten().any(|entry| {
                    entry
                        .path()
                        .join(disk_format::layout::DATABASE_DATA_DIR)
                        .exists()
                })
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => return Err(format!("cannot read {}: {error}", databases.display())),
    };
    if held {
        return Err(
            "a restore needs a fresh home: this one already holds a database registry or a store"
                .into(),
        );
    }
    Ok(())
}

/// The open database `id`. A store that was installed from a snapshot opened with the node.
/// One with no snapshot opens here, empty.
pub(super) async fn opened(host: &Host, id: &str) -> Result<Arc<Database>, String> {
    if let Some(database) = host.databases.get(id) {
        return Ok(database);
    }
    let row = host
        .owned
        .row_of(id)
        .ok_or_else(|| format!("database {id} is not registered"))?;
    let default = id == host.owned.default_id();
    let entry = databases::Entry::of_registry(&host.home, &row, default, true, true)?;
    host.install(entry).await?;
    host.databases
        .get(id)
        .ok_or_else(|| format!("database {id} did not open"))
}

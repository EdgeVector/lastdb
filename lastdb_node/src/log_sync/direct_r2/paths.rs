//! Local journal paths for one owned direct-R2 database.
//! The personal default keeps the historical home-root names; every other
//! owned database uses `direct-r2/<database_id>/`.

use std::path::{Path, PathBuf};

use cloud_log_storage::{BundleIndex, ObjectKey};

use super::DevPaths;

/// Build a `latest` key under `prefix` when present, else the legacy owner/database path.
pub(in crate::log_sync) fn latest_key(
    owner: &str,
    database: &str,
    prefix: Option<&str>,
) -> Result<ObjectKey, String> {
    match prefix {
        Some(prefix) => ObjectKey::latest_at(prefix),
        None => ObjectKey::latest(owner, database),
    }
}

/// Build a `streams` key under `prefix` when present, else the legacy owner/database path.
pub(in crate::log_sync) fn streams_key(
    owner: &str,
    database: &str,
    prefix: Option<&str>,
) -> Result<ObjectKey, String> {
    match prefix {
        Some(prefix) => ObjectKey::streams_at(prefix),
        None => ObjectKey::streams(owner, database),
    }
}

/// Build a `grants` key under `prefix` when present, else the legacy owner/database path.
pub(in crate::log_sync) fn grants_key(
    owner: &str,
    database: &str,
    prefix: Option<&str>,
) -> Result<ObjectKey, String> {
    match prefix {
        Some(prefix) => ObjectKey::grants_at(prefix),
        None => ObjectKey::grants(owner, database),
    }
}

/// Build a manifest key under `prefix` when present, else the legacy owner/database/generation path.
pub(in crate::log_sync) fn manifest_key(
    owner: &str,
    database: &str,
    generation: &str,
    manifest_id: &str,
    prefix: Option<&str>,
) -> Result<ObjectKey, String> {
    match prefix {
        Some(prefix) => ObjectKey::snapshot_manifest_at(prefix, manifest_id),
        None => ObjectKey::snapshot_manifest(owner, database, generation, manifest_id),
    }
}

/// Build a snapshot file key under `prefix` when present, else the legacy path.
pub(in crate::log_sync) fn snapshot_file_key(
    owner: &str,
    database: &str,
    generation: &str,
    file_id: &str,
    prefix: Option<&str>,
) -> Result<ObjectKey, String> {
    match prefix {
        Some(prefix) => ObjectKey::snapshot_file_at(prefix, file_id),
        None => ObjectKey::snapshot_file(owner, database, generation, file_id),
    }
}

/// Build a bundle key under `prefix` when present, else the legacy path.
pub(in crate::log_sync) fn bundle_key(
    owner: &str,
    database: &str,
    generation: &str,
    stream: &str,
    index: BundleIndex,
    prefix: Option<&str>,
) -> Result<ObjectKey, String> {
    match prefix {
        Some(prefix) => ObjectKey::bundle_at(prefix, stream, index),
        None => ObjectKey::bundle(owner, database, generation, stream, index),
    }
}

/// Durable journals for one owned database under `home`.
pub(in crate::log_sync) fn journals(home: &Path, database_id: &str, personal: &str) -> DevPaths {
    if database_id == personal {
        return DevPaths {
            bundle_journal: home.join("direct-r2-bundle.json"),
            cursor_file: home.join("direct-r2-progress.json"),
            metadata_journal: home.join("direct-r2-metadata.json"),
        };
    }
    let dir = home.join("direct-r2").join(database_id);
    DevPaths {
        bundle_journal: dir.join("bundle.json"),
        cursor_file: dir.join("progress.json"),
        metadata_journal: dir.join("metadata.json"),
    }
}

/// Create the per-database journal directory when the database is not personal.
pub(in crate::log_sync) fn ensure_dir(
    home: &Path,
    database_id: &str,
    personal: &str,
) -> Result<(), String> {
    if database_id == personal {
        return Ok(());
    }
    std::fs::create_dir_all(home.join("direct-r2").join(database_id))
        .map_err(|_| "cannot create direct R2 database journal directory".into())
}

pub(in crate::log_sync) fn genesis(home: &Path, database_id: &str, personal: &str) -> PathBuf {
    named(
        home,
        database_id,
        personal,
        "direct-r2-genesis.json",
        "genesis.json",
    )
}

pub(in crate::log_sync) fn ready(home: &Path, database_id: &str, personal: &str) -> PathBuf {
    named(
        home,
        database_id,
        personal,
        "direct-r2-ready.json",
        "ready.json",
    )
}

pub(in crate::log_sync) fn registration(home: &Path, database_id: &str, personal: &str) -> PathBuf {
    named(
        home,
        database_id,
        personal,
        "direct-r2-registration.json",
        "registration.json",
    )
}

/// The state of a change to a new device stream (`personal::writer_fork`).
pub(in crate::log_sync) fn writer_fork(home: &Path) -> PathBuf {
    home.join("direct-r2-writer-fork.json")
}

/// The entries signed again for a new device stream, one file for each database.
pub(in crate::log_sync) fn writer_fork_plans(home: &Path) -> PathBuf {
    home.join("direct-r2-writer-fork")
}

pub(super) fn inventory_journal(home: &Path) -> PathBuf {
    home.join("direct-r2-inventory.json")
}

/// The cursors of the log on the prefix before the present one, until it is read to its end.
pub(super) fn tail_for_cursor(cursor: &Path) -> PathBuf {
    let mut path = cursor.as_os_str().to_owned();
    path.push(".tail");
    path.into()
}

pub(super) fn registration_for_cursor(cursor: &Path) -> PathBuf {
    match cursor.file_name().and_then(|name| name.to_str()) {
        Some("progress.json") => cursor.with_file_name("registration.json"),
        _ => cursor.with_file_name("direct-r2-registration.json"),
    }
}

fn named(home: &Path, database_id: &str, personal: &str, root: &str, nested: &str) -> PathBuf {
    if database_id == personal {
        home.join(root)
    } else {
        home.join("direct-r2").join(database_id).join(nested)
    }
}

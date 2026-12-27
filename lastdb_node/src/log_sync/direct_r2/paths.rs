//! Local journal paths for one owned direct-R2 database.
//! The personal default keeps the historical home-root names; every other
//! owned database uses `direct-r2/<database_id>/`.

use std::path::{Path, PathBuf};

use super::DevPaths;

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

pub(super) fn genesis(home: &Path, database_id: &str, personal: &str) -> PathBuf {
    named(
        home,
        database_id,
        personal,
        "direct-r2-genesis.json",
        "genesis.json",
    )
}

pub(super) fn ready(home: &Path, database_id: &str, personal: &str) -> PathBuf {
    named(
        home,
        database_id,
        personal,
        "direct-r2-ready.json",
        "ready.json",
    )
}

pub(super) fn registration(home: &Path, database_id: &str, personal: &str) -> PathBuf {
    named(
        home,
        database_id,
        personal,
        "direct-r2-registration.json",
        "registration.json",
    )
}

pub(super) fn inventory_journal(home: &Path) -> PathBuf {
    home.join("direct-r2-inventory.json")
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

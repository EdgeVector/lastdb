//! Databases a pairing import has not created a store for yet.
//!
//! A derived database another device of this node created has no store here.
//! Listing its id lets the next boot create that store and fill it from the
//! relay. Once the store exists, the id is dropped, and a later missing store
//! is still an error. Homes that never paired are unchanged.

use std::path::Path;

const FILE: &str = disk_format::layout::LOG_SYNC_PAIRING_NEW_STORES_FILE;

pub(crate) fn record(home: &Path, ids: &[String]) -> Result<(), String> {
    if ids.is_empty() {
        return Ok(());
    }
    let mut body = String::new();
    for id in ids {
        body.push_str(id);
        body.push('\n');
    }
    crate::profile::private_fs::write_private(&path(home), body.as_bytes())
        .map_err(|error| format!("cannot record paired databases: {error}"))
}

pub fn may_create_store(home: &Path, id: &str, is_default: bool, given: bool) -> bool {
    is_default || given || store_may_be_created(home, id)
}

fn store_may_be_created(home: &Path, id: &str) -> bool {
    let path = path(home);
    let Ok(text) = std::fs::read_to_string(&path) else {
        return false;
    };
    if !text.lines().any(|line| line == id) {
        return false;
    }
    let marker = home
        .join(disk_format::layout::DATABASES_DIR)
        .join(id)
        .join(disk_format::layout::DATABASE_DATA_DIR)
        .join(disk_format::layout::NODE_MARKER);
    if !marker.is_file() {
        return true;
    }
    forget(&path, &text, id);
    false
}

fn forget(path: &Path, text: &str, id: &str) {
    let kept = text
        .lines()
        .filter(|line| *line != id && !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if kept.is_empty() {
        let _ = crate::profile::private_fs::remove_private(path);
        return;
    }
    let _ = crate::profile::private_fs::write_private(path, format!("{kept}\n").as_bytes());
}

fn path(home: &Path) -> std::path::PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR).join(FILE)
}

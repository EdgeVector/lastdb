//! Device id persistence for a node that has not contacted a relay.

use std::path::Path;

use lastdb_ffi::Node;

use super::safe;

/// A fresh open of a relay home with no relay writes no device id. `deviceId` mints one and
/// leaves it in `log-sync/device-id`.
pub(super) fn offline_device(root: &Path) -> Result<(), String> {
    std::env::remove_var("LASTDB_RELAY_URL");
    // A Direct Sync home names its device when it opens. This one stays a relay home.
    std::env::set_var("LASTDB_DEV_LOCAL_RELAY", "0");
    let home = root.join("offline");
    let node = Node::open(home.display().to_string(), None).map_err(|e| safe(&e.to_string()))?;
    if home.join("log-sync/device-id").exists() {
        return Err("an offline open wrote a device id before it was asked".into());
    }
    let id = node.device_id().map_err(|e| safe(&e.to_string()))?;
    let again = node.device_id().map_err(|e| safe(&e.to_string()))?;
    if again != id {
        return Err("the device id changed between reads".into());
    }
    drop(node);
    stored_device(&home, &id)
}

pub(super) fn stored_device(home: &Path, id: &str) -> Result<(), String> {
    let text =
        std::fs::read_to_string(home.join("log-sync/device-id")).map_err(|e| e.to_string())?;
    if text.trim() == id && hex_id(id) {
        Ok(())
    } else {
        Err("the device id is not stored in log-sync/device-id".into())
    }
}

pub(super) fn hex_id(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

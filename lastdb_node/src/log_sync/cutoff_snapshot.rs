//! After `remove_member`, Direct Sync must move the database once the grant ends.
//!
//! A snapshot taken while the grant is still in force lets an online member follow the
//! new prefix. One taken after `until_ms` cuts them off: the relay no longer names the
//! new place to them. This marker waits for that moment on every owner device.

use std::path::{Path, PathBuf};

use crate::host::Host;
use crate::profile::private_fs as disk;

const FILE: &str = "member-cutoff-ms";

fn path(home: &Path, database_id: &str) -> PathBuf {
    home.join(disk_format::layout::LOG_SYNC_DIR)
        .join(database_id)
        .join(FILE)
}

/// Remember that a snapshot is due once `until_ms` has passed. Keeps the soonest deadline.
pub(crate) fn schedule(home: &Path, database_id: &str, until_ms: u64) -> Result<(), String> {
    let path = path(home, database_id);
    let due =
        match disk::read_limited(&path, 32).map_err(|_| "cannot read the member-cutoff request")? {
            Some(bytes) => match std::str::from_utf8(&bytes)
                .ok()
                .and_then(|text| text.trim().parse::<u64>().ok())
            {
                Some(held) => held.min(until_ms),
                None => until_ms,
            },
            None => until_ms,
        };
    disk::write_private(&path, due.to_string().as_bytes())
        .map_err(|_| "cannot save the member-cutoff request".to_owned())
}

/// When a cutoff is due, ask for a snapshot. Otherwise return when to look again.
pub(crate) fn poll(host: &Host, database_id: &str) -> Result<Option<u64>, String> {
    let path = path(&host.home, database_id);
    let Some(bytes) =
        disk::read_limited(&path, 32).map_err(|_| "cannot read the member-cutoff request")?
    else {
        return Ok(None);
    };
    let Some(due) = std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| text.trim().parse::<u64>().ok())
    else {
        let _ = disk::remove_private(&path);
        return Ok(None);
    };
    let now = super::chain_grant::now_ms();
    if due > now {
        return Ok(Some(due));
    }
    super::request_snapshot(host, Some(database_id))?;
    disk::remove_private(&path).map_err(|_| "cannot retire the member-cutoff request")?;
    super::wake_loop(database_id);
    Ok(None)
}

//! Device pairing: the only sanctioned way the node seed leaves a device.
//!
//! `lastdb pair export` seals `identity.key`, the node key, the database list,
//! and the received read keys from the home registry into one mailbox object.
//! The object is sealed to the new device's one-time X25519 key and bound to
//! that device's mailbox address and expiry. The new device opens it in core,
//! confirms the node fingerprint, writes a fresh stream device id, and deletes
//! the one-time key and the mailbox object.
//!
//! This is off unless `LASTDB_PAIRING=1`. The shipping daemon does not call it.
//! No app-facing API returns the seed: [`crate::exec`] mailbox open refuses
//! [`NAMESPACE`] after decrypt.
//!
//! A paired device holds the node seed, so it is the owner, not a grantee.
//! There is no per-device node-key revoke and no node-key rotation. Publisher,
//! developer, and app keys still revoke through `lastdb app revoke`,
//! `lastdb app publish-key revoke`, and `lastdb cloud developer-key revoke`.
//! A grant's end time is `lastdb share remove-member`, which does not unpair a
//! device that already holds the seed. The one-time key is destroyed on import;
//! that is cleanup, not a new revocation protocol.

mod bundle;
mod canary;
mod code;
mod export;
mod import;
mod transfer;

use crate::mailbox::MailboxError;

pub use canary::seal_canary;
pub use code::show_code;
pub use export::{export, ExportReport};
pub use import::{
    cancel, commit, commit_for_host, poll, preview, CommitReport, HostCommit, Preview,
};

/// Core mailbox namespace. It cannot be an app id (`valid_app_id` rejects `:`).
pub const NAMESPACE: &str = "lastdb:core:pairing";

/// Prefix reserved for core mailbox objects. App open refuses every name under it.
pub const RESERVED_PREFIX: &str = "lastdb:core:";

pub const FLAG: &str = "LASTDB_PAIRING";

/// Loopback mailbox for the Linux proof. App mailbox HTTPS is unchanged.
pub const LOCAL_MAILBOX: &str = "LASTDB_DEV_LOCAL_MAILBOX";

pub const OFF: &str = "device pairing is off; set LASTDB_PAIRING=1 to use it";

pub const SIZE_ERROR: &str = "pairing export exceeds the 64 KiB mailbox cap";

pub(crate) const NOT_IN_MAILBOX: &str = "pairing object is not in the mailbox";

const SESSION_FILE: &str = disk_format::layout::LOG_SYNC_PAIRING_SESSION_FILE;
const TTL_MS: u64 = 10 * 60 * 1000;
const VERSION: u32 = 1;

pub fn enabled() -> bool {
    std::env::var(FLAG).is_ok_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "on" | "yes"
        )
    })
}

pub fn require_enabled() -> Result<(), String> {
    if enabled() {
        Ok(())
    } else {
        Err(OFF.into())
    }
}

pub fn is_reserved_namespace(app: &str) -> bool {
    app == NAMESPACE || app.starts_with(RESERVED_PREFIX)
}

fn map_mailbox(error: MailboxError) -> String {
    match error {
        MailboxError::SizeExceeded => SIZE_ERROR.into(),
        other => format!("pairing mailbox: {other}"),
    }
}

//! Device pairing: the only sanctioned way the node seed leaves a device.
//!
//! The formats are contracts in `portable_formats`: the node's QR code
//! (`pairing::PairOffer`, `LASTDB:PAIR1/…`), the new device's code
//! (`pairing::JoinRequest`, `LASTDB:JOIN1/…`) and the sealed bundle
//! (`pairing_bundle::PairingBundle`, with its own database rows and version). The
//! private session file (`disk_format::dto_home::PairingSessionFile`) has its own
//! version, [`SESSION_VERSION`].
//!
//! `lastdb pair export` seals `identity.key`, the node key, and the database rows
//! with their received read keys into one mailbox object. The object is sealed
//! to the new device's one-time X25519 key and bound to that device's mailbox
//! address and the code's expiry. The new device opens it in core, confirms the
//! node fingerprint, copies the databases the owner published (`restore`), writes
//! its registry in its own home format and a fresh stream device id, and deletes the one-time key and the mailbox object.
//!
//! `lastdb pair qr` is the shipping path: the owner's node shows a QR code, and
//! a phone scans it (see [`qr`]); neither side needs a flag. The QR code is a
//! secret for its 5 minutes, like the recovery phrase. The pairing it makes is
//! a plain copy of this node's identity with no time limit, and LastDB never
//! deletes the phone's copy. Only the transfer codes expire (5 and 10 minutes).
//!
//! The phone-shown code path (`show-code`, then `pair export` on the node) and
//! the canary are off unless `LASTDB_PAIRING=1`; the shipping daemon does not
//! call them. No app-facing API returns the seed: [`crate::exec`] mailbox open
//! refuses [`NAMESPACE`] after decrypt.
//!
//! A paired device holds the node seed, so it is the owner, not a grantee.
//! There is no per-device node-key revoke and no node-key rotation. Publisher,
//! developer, and app keys still revoke through `lastdb app revoke`,
//! `lastdb app publish-key revoke`, and `lastdb cloud developer-key revoke`.
//! Ending a grant (the `remove_member` database action) does not unpair a
//! device that already holds the seed. The one-time key is destroyed on import;
//! that is cleanup, not a new revocation protocol.

mod bundle;
mod canary;
mod code;
mod export;
mod import;
pub mod qr;
mod restore;
mod transfer;

use crate::mailbox::MailboxError;

pub use canary::seal_canary;
pub use code::show_code;
pub use export::{export, ExportReport};
pub use import::{
    cancel, commit, commit_for_host, poll, preview, CommitReport, HostCommit, Preview,
};

pub use crate::mailbox::{is_reserved_namespace, NAMESPACE, RESERVED_PREFIX};

pub const FLAG: &str = "LASTDB_PAIRING";

/// Loopback mailbox for the Linux proof. App mailbox HTTPS is unchanged.
pub const LOCAL_MAILBOX: &str = "LASTDB_DEV_LOCAL_MAILBOX";

pub const OFF: &str = "device pairing is off; set LASTDB_PAIRING=1 to use it";

pub const SIZE_ERROR: &str = "pairing export exceeds the 64 KiB mailbox cap";

pub(crate) const NOT_IN_MAILBOX: &str = "pairing object is not in the mailbox";

/// The text of a code or bundle that cannot be used.
pub(crate) const INVALID: &str = "pairing code is not valid";

const SESSION_FILE: &str = disk_format::layout::LOG_SYNC_PAIRING_SESSION_FILE;
/// The version of the private session file. The codes and the bundle have their own versions
/// in `portable_formats`.
const SESSION_VERSION: u32 = 1;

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

fn map_mailbox(error: MailboxError) -> String {
    match error {
        MailboxError::SizeExceeded => SIZE_ERROR.into(),
        other => format!("pairing mailbox: {other}"),
    }
}

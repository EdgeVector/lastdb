//! The formats people keep and pass around.
//!
//! A person copies, scans, stores or forwards these values, so a value outlives the build
//! that wrote it. Each format follows the same rules:
//!
//! - The version is written once, in the prefix of the text (`LASTDB:PAIR1/`,
//!   `lastdb-read-v2.`), or in the `version` member of a stored object. It is never repeated
//!   inside the value.
//! - A reader ignores a parameter or member it does not know.
//! - A version above the one a reader knows is its own error ([`TooNew`]): the person is told
//!   to update the app, not that the value is broken.
//! - `vectors/formats.json` holds sample values. `vectors/write_vectors.py` wrote them as a
//!   second implementation, and the `portable-format-vectors` program checks this crate
//!   against them in the Contract documents job of ci-required.
//!
//! The formats:
//!
//! - [`pairing`]: the QR code a node shows (`LASTDB:PAIR1/`) and the code a new device shows
//!   (`LASTDB:JOIN1/`). Both are one-time transfer codes with an expiry.
//! - [`pairing_bundle`]: the sealed identity a pairing moves, with its own database rows.
//! - [`share_link`]: the open read link of a database (`lastdb-read-v2.`).
//! - [`install_receipt`]: `lastdb-app-install.json`, the receipt of an installed app.
//! - [`recovery`]: the recovery phrase and what it gives.
//!
//! No clock, no I/O, no randomness: a caller gives every time, key and secret.

pub mod base32;
pub mod install_receipt;
pub mod pairing;
pub mod pairing_bundle;
pub mod recovery;
pub mod share_link;

/// A value written by a newer LastDB than this reader. `what` names the value; `version` is
/// the version it states.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("this {what} needs a newer LastDB (version {version}); update the app")]
pub struct TooNew {
    pub what: &'static str,
    pub version: u64,
}

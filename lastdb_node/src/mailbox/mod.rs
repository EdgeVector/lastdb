//! Opaque mailbox transport. App callers require the `mailbox` permission.
//!
//! Consent-code invites do not call this module. It seals a mailbox object to
//! the receiver, asks LastDB Cloud for a 5-minute upload URL, PUTs the signed size
//! and SHA-256, and reads `m/` and `d/` from the public host.

mod http;
pub mod invite;
mod seal;
mod transfer;

use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

pub use seal::{open_deliver, open_mailbox, seal_deliver, seal_mailbox};
pub use transfer::{
    complete_presigned_upload, fetch_public, invite_upload, presign_invite_upload, MailboxClient,
    StoredObject,
};

use encrypted_mailbox::{ContractError, ObjectAddress, ObjectKind};

use crate::profile::endpoints::{mailbox_origin_for, Environment};

/// Process environment that overrides the per-home mailbox setting.
///
/// `0`, `false`, `off`, and `no` force mailbox off. `1`, `true`, `on`, and
/// `yes` force it on. Any other non-empty value forces it off. Unset or blank
/// leaves the home marker, which defaults to on.
pub const MAILBOX_FLAG: &str = "LASTDB_MAILBOX";

/// Whether this process allows mailbox operations.
///
/// On unless [`MAILBOX_FLAG`] forces mailbox off. The per-home marker is
/// applied by [`enabled_for_home`].
#[must_use]
pub fn enabled() -> bool {
    !matches!(flag(), Flag::Off)
}

/// Whether mailbox is on for `home`. [`MAILBOX_FLAG`] overrides the home file.
///
/// When the variable is unset or blank, a regular
/// [`disk_format::layout::MAILBOX_DISABLED_FILE`] turns mailbox off. A missing
/// file, or a path that is not a regular file, leaves mailbox on.
#[must_use]
pub fn enabled_for_home(home: &Path) -> bool {
    match flag() {
        Flag::Off => false,
        Flag::On => true,
        Flag::Default => !home_opted_out(home),
    }
}

/// Refuse a home that turned mailbox off, then create its mailbox directories.
pub fn prepare_home(home: &Path) -> Result<(), MailboxError> {
    if !enabled_for_home(home) {
        return Err(MailboxError::Disabled);
    }
    invite::prepare_home_dirs(home)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Flag {
    Default,
    On,
    Off,
}

fn flag() -> Flag {
    let Ok(raw) = std::env::var(MAILBOX_FLAG) else {
        return Flag::Default;
    };
    let word = raw.trim();
    if word.is_empty() {
        return Flag::Default;
    }
    if off_word(word) {
        return Flag::Off;
    }
    if on_word(word) {
        return Flag::On;
    }
    warn_unrecognized();
    Flag::Off
}

fn off_word(word: &str) -> bool {
    word.eq_ignore_ascii_case("0")
        || word.eq_ignore_ascii_case("false")
        || word.eq_ignore_ascii_case("off")
        || word.eq_ignore_ascii_case("no")
}

fn on_word(word: &str) -> bool {
    word.eq_ignore_ascii_case("1")
        || word.eq_ignore_ascii_case("true")
        || word.eq_ignore_ascii_case("on")
        || word.eq_ignore_ascii_case("yes")
}

fn home_opted_out(home: &Path) -> bool {
    let path = home.join(disk_format::layout::MAILBOX_DISABLED_FILE);
    std::fs::symlink_metadata(path).is_ok_and(|meta| meta.is_file())
}

fn warn_unrecognized() {
    static WARNED: AtomicBool = AtomicBool::new(false);
    if !WARNED.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            target: "lastdb_node::mailbox",
            "LASTDB_MAILBOX is set to an unrecognized value; mailbox stays off"
        );
    }
}

/// Public GET URL for one object. The host follows `env`.
pub fn public_read_url(
    env: Environment,
    kind: ObjectKind,
    address: &ObjectAddress,
) -> Result<String, MailboxError> {
    let origin = mailbox_origin_for(env).trim_end_matches('/');
    if origin.is_empty() {
        return Err(empty_endpoint(env, "mailbox_origin"));
    }
    let key = match kind {
        ObjectKind::Mailbox => address.mailbox_key(),
        ObjectKind::DeliverObject => address.deliver_key(),
    };
    Ok(format!("{origin}/{key}"))
}

pub(super) fn empty_endpoint(env: Environment, field: &'static str) -> MailboxError {
    if env == Environment::Dev {
        MailboxError::EmptyDevEndpoint(field)
    } else {
        MailboxError::Configuration(field)
    }
}

pub(super) fn ensure_enabled() -> Result<(), MailboxError> {
    if enabled() {
        Ok(())
    } else {
        Err(MailboxError::Disabled)
    }
}

pub(super) fn contract_err(err: ContractError) -> MailboxError {
    match err {
        ContractError::Invalid(field) => MailboxError::Contract(field),
        ContractError::Signature | ContractError::Encoding => MailboxError::Contract("object"),
    }
}

/// Refusal from the mailbox client. Display text does not include keys or tokens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MailboxError {
    /// Mailbox is off for this process or home.
    Disabled,
    /// A caller-supplied setting is unusable.
    Configuration(&'static str),
    /// A DEV endpoint resolved empty. Display adds a rejection reason when one was recorded.
    EmptyDevEndpoint(&'static str),
    /// The object or request does not match the mailbox contract.
    Contract(&'static str),
    /// Seal or open failed.
    Seal,
    /// HTTP 409 or 412 on a write-once `m/` object.
    WriteOnce,
    /// HTTP 403 because a live `d/` object belongs to another account.
    CrossAccount,
    /// HTTP 403 because the account is not currently paid.
    PaymentRequired,
    /// The object is larger than its kind cap.
    SizeExceeded,
    /// HTTP 429, including the storage quota refusal.
    RateLimited,
    /// The invite token's end has passed.
    Expired,
    /// The request address holds a different object's bytes.
    AlreadyUsed,
    /// A 5-minute presigned upload window expired before object PUT completed.
    UploadWindowExpired,
    /// LastDB Cloud rejected the single-use invite voucher and no remote request object exists.
    VoucherRejected,
    /// The HTTP exchange did not complete.
    Transport,
    /// Another HTTP status.
    Status(u16),
}

impl MailboxError {
    /// Whether another HTTP attempt may succeed without changing the request.
    #[must_use]
    pub const fn is_transient(self) -> bool {
        matches!(self, Self::Transport | Self::RateLimited)
            || matches!(self, Self::Status(code) if code == 408 || (code >= 500 && code <= 599))
    }
}

impl fmt::Display for MailboxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => f.write_str("mailbox client is off"),
            Self::Configuration(field) => write!(f, "mailbox configuration: {field}"),
            Self::EmptyDevEndpoint(field) => {
                write!(f, "mailbox configuration: {field}")?;
                if let Some(reason) = crate::profile::endpoints::rejected_dev_config_reason() {
                    write!(f, "; runtime DEV config was rejected: {reason}")?;
                }
                Ok(())
            }
            Self::Contract(field) => write!(f, "mailbox contract: {field}"),
            Self::Seal => f.write_str("mailbox seal failed"),
            Self::WriteOnce => f.write_str("mailbox object already exists"),
            Self::CrossAccount => f.write_str("deliver object belongs to another account"),
            Self::PaymentRequired => f.write_str("mailbox upload requires a paid account"),
            Self::SizeExceeded => f.write_str("mailbox object exceeds its size cap"),
            Self::RateLimited => f.write_str("mailbox upload is rate limited"),
            Self::Expired => f.write_str("mailbox invite has ended"),
            Self::AlreadyUsed => f.write_str("mailbox invite was already used"),
            Self::UploadWindowExpired => f.write_str(
                "mailbox invite upload window expired before delivery completed; create a new invite",
            ),
            Self::VoucherRejected => {
                f.write_str("invite voucher is invalid, expired, or already used")
            }
            Self::Transport => f.write_str("mailbox transport failed"),
            Self::Status(code) => write!(f, "mailbox request failed: {code}"),
        }
    }
}

impl std::error::Error for MailboxError {}

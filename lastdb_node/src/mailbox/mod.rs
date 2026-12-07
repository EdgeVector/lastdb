//! Mailbox client. Off unless [`MAILBOX_FLAG`] is `1`.
//!
//! Consent-code invites do not call this module. It seals a mailbox object to
//! the receiver, asks ExeMem for a 5-minute upload URL, PUTs the signed size
//! and SHA-256, and reads `m/` and `d/` from the public host.

mod http;
pub mod invite;
mod seal;
mod transfer;

use std::fmt;

pub use seal::{open_deliver, open_mailbox, seal_deliver, seal_mailbox};
pub use transfer::{
    complete_presigned_upload, fetch_public, invite_upload, presign_invite_upload, MailboxClient,
    StoredObject,
};

use encrypted_mailbox::{ContractError, ObjectAddress, ObjectKind};

use crate::profile::endpoints::{mailbox_origin_for, Environment};

/// Process environment that turns the client on. Any other value, including
/// unset, leaves every operation refused.
pub const MAILBOX_FLAG: &str = "LASTDB_MAILBOX";

/// Whether [`MAILBOX_FLAG`] is exactly `1`.
#[must_use]
pub fn enabled() -> bool {
    matches!(std::env::var(MAILBOX_FLAG).as_deref(), Ok("1"))
}

/// Public GET URL for one object. The host follows `env`.
pub fn public_read_url(
    env: Environment,
    kind: ObjectKind,
    address: &ObjectAddress,
) -> Result<String, MailboxError> {
    ensure_enabled()?;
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
    /// [`MAILBOX_FLAG`] is not `1`.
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
            Self::Transport => f.write_str("mailbox transport failed"),
            Self::Status(code) => write!(f, "mailbox request failed: {code}"),
        }
    }
}

impl std::error::Error for MailboxError {}

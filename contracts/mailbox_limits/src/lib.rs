//! Shared wire size limits for mailbox and deliver objects.

#![deny(clippy::disallowed_methods, clippy::disallowed_types)]
#![warn(missing_docs)]

/// Largest sealed mailbox object, in bytes.
pub const MAX_MAILBOX_OBJECT_BYTES: usize = 64 * 1024;
/// Largest sealed deliver object, in bytes.
pub const MAX_DELIVER_OBJECT_BYTES: usize = 10 * 1024 * 1024;

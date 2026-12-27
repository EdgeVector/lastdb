//! Read-only direct-R2 driver for public `any -> read` ShareLinks.
//!
//! Runs on classic (relay) homes. The viewer's node key need not be enrolled or
//! subscribed. Ciphertext comes from the dedicated read origin; B2 attachments
//! still use the ShareLink relay. Never constructs [`super::DirectWriter`] or
//! calls `/relay/v5/log/put`.

mod apply;
mod grant;
mod join;
mod link;
mod select;
mod stage;
mod turn;

pub(in crate::log_sync) use join::open_waiting;
pub(in crate::log_sync) use link::is_given_direct_r2;
pub(in crate::log_sync) use turn::step;

use crate::host::Host;

/// True when this registered database should use the public direct-R2 reader
/// instead of the classic relay personal turn.
#[must_use]
pub(in crate::log_sync) fn drives(host: &Host, database_id: &str) -> bool {
    is_given_direct_r2(host, database_id)
}

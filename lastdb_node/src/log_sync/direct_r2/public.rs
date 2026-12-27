//! Read-only direct-R2 driver for public `any -> read` ShareLinks.
//!
//! Runs on classic (relay) homes. The viewer's node key need not be enrolled or
//! subscribed. Ciphertext comes from the dedicated read origin; B2 attachments
//! still use the ShareLink relay. Never constructs [`super::DirectWriter`] or
//! calls `/relay/v5/log/put`.

mod grant;
mod turn;

pub(super) use grant::require_public_read;
pub(super) use turn::catch_up_until_public;
pub(in crate::log_sync) use turn::step;

use super::share::is_given_direct_r2;
use crate::host::Host;

/// True when this registered database should use the public direct-R2 reader
/// instead of the classic relay personal turn.
///
/// Direct-R2 homes route Given+locator shares through the
/// DevSupervisor member driver, including public `any -> read` accepts that
/// admit as readers. The public reader is classic-home only.
#[must_use]
pub(in crate::log_sync) fn drives(host: &Host, database_id: &str) -> bool {
    !host.direct_r2 && is_given_direct_r2(host, database_id)
}

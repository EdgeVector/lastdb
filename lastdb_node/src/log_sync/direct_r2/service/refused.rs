//! Report a turn that ended without its work, and plan the next try.

use std::time::Duration;

use super::super::metrics::trace;
use super::super::supervisor::DevSupervisor;
use super::super::DevDriver;
use super::status::report_error;
use crate::host::Host;

pub(super) struct RefusedTurn<'a> {
    pub id: &'a str,
    pub driver: Option<DevDriver>,
    pub position: Option<(u64, u64)>,
    pub diagnostic: &'a str,
    pub reason: &'a str,
    pub wait: Duration,
}

pub(super) fn refuse_turn(host: &Host, supervisor: &mut DevSupervisor, refused: RefusedTurn<'_>) {
    let RefusedTurn {
        id,
        driver,
        position,
        diagnostic,
        reason,
        wait,
    } = refused;
    trace::failure("turn", diagnostic);
    tracing::debug!(target: "lastdbd::log_sync", %id, error = diagnostic, "the direct R2 turn of a database failed; the others run");
    if let Some((head, acked)) = position {
        report_error(host, id, head, acked, reason);
    }
    supervisor.end(id, driver, wait, true);
}

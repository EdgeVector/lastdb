//! Correlate a durable queue turn with the requests it served in generated homes.
//! No keys, values, paths, database identities or untrusted strings enter this stream.
use crate::storage::CommitTiming;
use std::time::{Duration, Instant};

pub(super) fn enabled(timing: Option<&dyn CommitTiming>) -> bool {
    timing.is_some()
}

fn micros(timing: &dyn CommitTiming) -> u128 {
    timing.wall_micros().unwrap_or_default()
}

pub(super) fn turn_start(timing: Option<&dyn CommitTiming>) -> Option<(u128, Instant)> {
    let timing = timing?;
    Some((micros(timing), Instant::now()))
}

pub(super) fn end_turn(
    timing: Option<&dyn CommitTiming>,
    timer: Option<(u128, Instant)>,
    last: u64,
    count: usize,
) {
    let (Some(timing), Some((start, clock))) = (timing, timer) else {
        return;
    };
    let duration = clock.elapsed().as_nanos();
    timing.emit(&format!(
        "lastdb_commit event=turn start_us={start} duration_ns={duration} last={last} count={count}\n"
    ));
}

#[derive(Clone, Copy)]
pub(in crate::storage::disk_pack) struct RequestClocks {
    pub sequence: u64,
    pub asked: Instant,
    pub resumed: Instant,
    pub gate: Duration,
    pub sealed: Duration,
    pub publication: Duration,
    pub staged: Duration,
}

pub(in crate::storage::disk_pack) fn request(
    timing: Option<&dyn CommitTiming>,
    clocks: RequestClocks,
) {
    let Some(timing) = timing else {
        return;
    };
    let Some(task) = tokio::task::try_id() else {
        return;
    };
    let start = micros(timing).saturating_sub(clocks.asked.elapsed().as_micros());
    let elapsed = clocks.resumed.duration_since(clocks.asked);
    timing.emit(&format!(
        "lastdb_commit event=request start_us={start} duration_ns={} task={task} seq={} prepare_ns={} sealed_ns={} publication_ns={} stage_ns={}\n",
        elapsed.as_nanos(),
        clocks.sequence,
        clocks.gate.saturating_sub(clocks.sealed).as_nanos(),
        clocks.sealed.as_nanos(),
        clocks.publication.as_nanos(),
        clocks.staged.as_nanos()
    ));
}

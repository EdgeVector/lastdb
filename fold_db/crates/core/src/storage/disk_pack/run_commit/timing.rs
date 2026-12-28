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

pub(in crate::storage::disk_pack) fn request(
    timing: Option<&dyn CommitTiming>,
    sequence: u64,
    asked: Instant,
    resumed: Instant,
    gate: Duration,
    sealed: Duration,
    publication: Duration,
    staged: Duration,
) {
    let Some(timing) = timing else {
        return;
    };
    let Some(task) = tokio::task::try_id() else {
        return;
    };
    let start = micros(timing).saturating_sub(asked.elapsed().as_micros());
    let elapsed = resumed.duration_since(asked);
    timing.emit(&format!(
        "lastdb_commit event=request start_us={start} duration_ns={} task={task} seq={sequence} prepare_ns={} sealed_ns={} publication_ns={} stage_ns={}\n",
        elapsed.as_nanos(),
        gate.saturating_sub(sealed).as_nanos(),
        sealed.as_nanos(),
        publication.as_nanos(),
        staged.as_nanos()
    ));
}

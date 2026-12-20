//! Correlate a durable queue turn with the requests it served in generated homes.
//! No keys, values, paths, database identities or untrusted strings enter this stream.
use std::io::Write;
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub(super) fn enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var("LASTDB_COMMIT_TIMING").as_deref() == Ok("1")
            && std::env::var("LASTDB_ISOLATED_COPY").as_deref() == Ok("1")
    })
}

fn micros() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
}

pub(super) fn turn_start() -> Option<(u128, Instant)> {
    enabled().then(|| (micros(), Instant::now()))
}

pub(super) fn end_turn(timer: Option<(u128, Instant)>, last: u64, count: usize) {
    if let Some((start, clock)) = timer {
        let _ =
            writeln!(std::io::stderr().lock(),
            "lastdb_commit event=turn start_us={start} duration_ns={} last={last} count={count}",
            clock.elapsed().as_nanos());
    }
}

pub(in crate::storage::disk_pack) fn request(
    sequence: u64,
    asked: Instant,
    gate: Duration,
    sealed: Duration,
    publication: Duration,
    staged: Duration,
) {
    if !enabled() {
        return;
    }
    let Some(task) = tokio::task::try_id() else {
        return;
    };
    let elapsed = asked.elapsed();
    let start = micros().saturating_sub(elapsed.as_micros());
    let _ = writeln!(std::io::stderr().lock(),
        "lastdb_commit event=request start_us={start} duration_ns={} task={task} seq={sequence} prepare_ns={} sealed_ns={} publication_ns={} stage_ns={}",
        elapsed.as_nanos(), gate.saturating_sub(sealed).as_nanos(), sealed.as_nanos(),
        publication.as_nanos(), staged.as_nanos());
}

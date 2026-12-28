//! Optional storage clocks for generated benchmark homes. Use wall time to
//! align intervals across threads, and monotonic time for their durations.

use crate::CommitTiming;
use std::sync::Arc;
use std::time::Instant;

pub(in crate::disk_run::home) type Timing = Option<Arc<dyn CommitTiming>>;

struct Clock {
    start_us: u128,
    start: Instant,
    sink: Arc<dyn CommitTiming>,
}

impl Clock {
    fn start(timing: &Timing) -> Option<Self> {
        let sink = Arc::clone(timing.as_ref()?);
        Some(Self {
            start_us: sink.wall_micros()?,
            start: Instant::now(),
            sink,
        })
    }

    fn emit(&self, event: &str, fields: std::fmt::Arguments<'_>) {
        let line = format!(
            "lastdb_commit event={event} start_us={} duration_ns={}{}\n",
            self.start_us,
            self.start.elapsed().as_nanos(),
            fields
        );
        self.sink.emit(&line);
    }
}

pub(in crate::disk_run::home) struct Activity {
    event: &'static str,
    clock: Clock,
}

impl Activity {
    pub(in crate::disk_run::home) fn start(timing: &Timing, event: &'static str) -> Option<Self> {
        Clock::start(timing).map(|clock| Self { event, clock })
    }
}

impl Drop for Activity {
    fn drop(&mut self) {
        self.clock.emit(self.event, format_args!(""));
    }
}

pub(in crate::disk_run::home) enum Step {
    Lock,
    Encode,
    Switch,
    Write,
    Sync,
    Memory,
}

#[derive(Default)]
struct Parts {
    lock_ns: u128,
    encode_ns: u128,
    switch_ns: u128,
    write_start_us: u128,
    write_ns: u128,
    sync_start_us: u128,
    sync_ns: u128,
    memory_ns: u128,
}

/// An append owns the clocks for a single frame, even when a group of callers shares it.
pub(in crate::disk_run::home) struct Append(Option<(Clock, Parts)>);

impl Append {
    pub(in crate::disk_run::home) fn start(timing: &Timing) -> Self {
        Self(Clock::start(timing).map(|clock| (clock, Parts::default())))
    }

    pub(in crate::disk_run::home) fn measure<T>(
        &mut self,
        step: Step,
        op: impl FnOnce() -> T,
    ) -> T {
        let Some((clock, parts)) = &mut self.0 else {
            return op();
        };
        let start = Instant::now();
        let result = op();
        let ns = start.elapsed().as_nanos();
        let start_us = clock.start_us + start.duration_since(clock.start).as_micros();
        match step {
            Step::Lock => parts.lock_ns = ns,
            Step::Encode => parts.encode_ns = ns,
            Step::Switch => parts.switch_ns = ns,
            Step::Memory => parts.memory_ns = ns,
            Step::Write => {
                parts.write_start_us = start_us;
                parts.write_ns = ns;
            }
            Step::Sync => {
                parts.sync_start_us = start_us;
                parts.sync_ns = ns;
            }
        }
        result
    }

    pub(in crate::disk_run::home) fn finish(self, ctr: u64, bytes: usize) {
        let Some((clock, parts)) = self.0 else {
            return;
        };
        clock.emit(
            "append",
            format_args!(
                " ctr={ctr} bytes={bytes} lock_ns={} encode_ns={} switch_ns={} \
                 write_start_us={} write_ns={} sync_start_us={} sync_ns={} memory_ns={}",
                parts.lock_ns,
                parts.encode_ns,
                parts.switch_ns,
                parts.write_start_us,
                parts.write_ns,
                parts.sync_start_us,
                parts.sync_ns,
                parts.memory_ns
            ),
        );
    }
}

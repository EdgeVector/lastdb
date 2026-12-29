//! Read times for one bounded caller, client and route. The same table lock
//! protects the call counters and both sets of phase totals. Keep the phases
//! of one slowest request together, even when aggregating history.

use disk_format::dto_ops::{OpsReadPhasesSample, OpsReadTimingSample};
use lastdb_api::{OpsReadPhases, OpsReadTiming};

#[derive(Default)]
pub(super) struct Totals {
    pub(super) all: OpsReadPhases,
    recent: OpsReadPhases,
}

impl Totals {
    pub(super) fn add(&mut self, read: &OpsReadTiming) {
        merge_read(&mut self.all, read, read);
        merge_read(&mut self.recent, read, read);
    }

    pub(super) fn sample(&mut self) -> OpsReadPhasesSample {
        let recent = std::mem::take(&mut self.recent);
        OpsReadPhasesSample {
            total: sample(&recent.total),
            slowest: sample(&recent.slowest),
        }
    }
}

/// CPU overlaps wall time and covers only the worker. Some older history
/// rows have no phases. Select the slowest of the measured reads only.
fn wall(t: &OpsReadTiming) -> u64 {
    t.receive_ns
        .saturating_add(t.execute_ns)
        .saturating_add(t.encode_ns)
        .saturating_add(t.send_ns)
}

pub(crate) fn merge_read(all: &mut OpsReadPhases, total: &OpsReadTiming, slowest: &OpsReadTiming) {
    let t = &mut all.total;
    t.reads = t.reads.saturating_add(total.reads);
    t.receive_ns = t.receive_ns.saturating_add(total.receive_ns);
    t.execute_ns = t.execute_ns.saturating_add(total.execute_ns);
    t.encode_ns = t.encode_ns.saturating_add(total.encode_ns);
    t.send_ns = t.send_ns.saturating_add(total.send_ns);
    t.worker_cpu_ns = t.worker_cpu_ns.saturating_add(total.worker_cpu_ns);
    t.cpu_samples = t.cpu_samples.saturating_add(total.cpu_samples);
    t.response_bytes = t.response_bytes.saturating_add(total.response_bytes);
    t.send_errors = t.send_errors.saturating_add(total.send_errors);
    if all.slowest.reads == 0 || wall(slowest) > wall(&all.slowest) {
        all.slowest.clone_from(slowest);
    }
}

fn sample(t: &OpsReadTiming) -> OpsReadTimingSample {
    OpsReadTimingSample {
        reads: t.reads,
        receive_ns: t.receive_ns,
        execute_ns: t.execute_ns,
        encode_ns: t.encode_ns,
        send_ns: t.send_ns,
        worker_cpu_ns: t.worker_cpu_ns,
        cpu_samples: t.cpu_samples,
        response_bytes: t.response_bytes,
        send_errors: t.send_errors,
    }
}

pub(crate) fn read_from_sample(t: &OpsReadTimingSample) -> OpsReadTiming {
    OpsReadTiming {
        reads: t.reads,
        receive_ns: t.receive_ns,
        execute_ns: t.execute_ns,
        encode_ns: t.encode_ns,
        send_ns: t.send_ns,
        worker_cpu_ns: t.worker_cpu_ns,
        cpu_samples: t.cpu_samples,
        response_bytes: t.response_bytes,
        send_errors: t.send_errors,
    }
}

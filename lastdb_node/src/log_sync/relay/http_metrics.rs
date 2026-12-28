//! Optional runner-local accounting for signed relay attempts and successful direct lookups.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

/// Per-process bound for optional relay HTTP accounting.
const MAX_RECORDS: usize = 2048;
const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;
const MAX_LINE_BYTES: usize = 512;

#[derive(Default)]
struct WriterState {
    records_written: usize,
    overflow_reported: bool,
}

/// Record one real API attempt only when the CI runner explicitly opts in.
/// Each process owns its own file; the mutex serializes calls made by its threads.
pub(super) fn record_attempt(
    route: &str,
    attempt: u32,
    status: Option<u16>,
    request_body_bytes: usize,
    response_body_bytes: usize,
) {
    static STATE: OnceLock<Mutex<WriterState>> = OnceLock::new();
    record(&STATE, "jsonl", || {
        serde_json::json!({
            "version": 1,
            "run_id": std::env::var("GITHUB_RUN_ID").ok(),
            "method": "POST",
            "route": route,
            "attempt": attempt,
            "status": status,
            "request_body_bytes": request_body_bytes,
            "response_body_bytes": response_body_bytes,
        })
    });
}

/// Keep provider reads separate from signed relay traffic. Never record URLs or database IDs.
pub(super) fn record_discovery(response_body_bytes: usize, advanced: bool, snapshot: bool) {
    static STATE: OnceLock<Mutex<WriterState>> = OnceLock::new();
    record(&STATE, "r2", || {
        serde_json::json!({
            "version": 1,
            "run_id": std::env::var("GITHUB_RUN_ID").ok(),
            "method": "GET",
            "route": "r2/discovery",
            "attempt": 1,
            "status": 200,
            "request_body_bytes": 0,
            "response_body_bytes": response_body_bytes,
            "advanced": advanced,
            "snapshot": snapshot,
        })
    });
}

fn record(
    writer: &OnceLock<Mutex<WriterState>>,
    extension: &str,
    make_record: impl FnOnce() -> serde_json::Value,
) {
    let Some(prefix) =
        std::env::var_os("LASTDB_RELAY_HTTP_METRICS_FILE").filter(|value| !value.is_empty())
    else {
        return;
    };
    let mut state = writer
        .get_or_init(|| Mutex::new(WriterState::default()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let path = PathBuf::from(format!(
        "{}.{}.{extension}",
        prefix.to_string_lossy(),
        os_compat::process_id()
    ));

    if state.records_written >= MAX_RECORDS {
        if !state.overflow_reported {
            let marker = serde_json::json!({
                "version": 1,
                "run_id": std::env::var("GITHUB_RUN_ID").ok(),
                "truncated": true,
                "reason": "attempt_cap",
            });
            if let Ok(mut line) = serde_json::to_vec(&marker) {
                line.push(b'\n');
                if append_line(&path, &line) {
                    state.overflow_reported = true;
                }
            }
        }
        return;
    }

    let Ok(mut line) = serde_json::to_vec(&make_record()) else {
        return;
    };
    line.push(b'\n');
    if append_line(&path, &line) {
        state.records_written += 1;
    }
}

/// Ignore all file failures so local accounting cannot change request outcomes.
fn append_line(path: &PathBuf, line: &[u8]) -> bool {
    if line.len() > MAX_LINE_BYTES {
        return false;
    }
    let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
        return false;
    };
    let Ok(metadata) = file.metadata() else {
        return false;
    };
    if metadata.len().saturating_add(line.len() as u64) > MAX_FILE_BYTES {
        return false;
    }
    file.write_all(line).is_ok()
}

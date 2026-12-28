//! Process flags and the commit-timing sink, read once at the node shell.

use std::io::Write;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use fold_db::fold_db_core::factory::FoldDbOptions;
use fold_db::storage::disk_backup::accepted::CaptureAuthor;
use fold_db::storage::CommitTiming;

/// Environment that enables writing chunked record files.
pub(crate) const FILE_CHUNKS_FLAG: &str = "LASTDB_FILE_CHUNKS";

struct StderrCommitTiming;

impl CommitTiming for StderrCommitTiming {
    fn wall_micros(&self) -> Option<u128> {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|elapsed| elapsed.as_micros())
    }

    fn emit(&self, line: &str) {
        let _ = std::io::stderr().lock().write_all(line.as_bytes());
    }
}

fn commit_timing() -> Option<Arc<dyn CommitTiming>> {
    let enabled = std::env::var("LASTDB_COMMIT_TIMING").as_deref() == Ok("1")
        && std::env::var("LASTDB_ISOLATED_COPY").as_deref() == Ok("1");
    enabled.then(|| Arc::new(StderrCommitTiming) as Arc<dyn CommitTiming>)
}

/// Construction inputs for one store, with the shell's process flags filled in.
pub(crate) fn fold_db_options(
    capture_accepted: bool,
    capture_author: Option<Arc<dyn CaptureAuthor>>,
) -> FoldDbOptions {
    FoldDbOptions {
        capture_accepted,
        capture_author,
        file_chunks_write: fold_db::env_flag::var_truthy(FILE_CHUNKS_FLAG),
        commit_timing: commit_timing(),
    }
}

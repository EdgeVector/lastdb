//! Opt-in, value-free record of Direct Sync transfers for the live DEV proof.
//! Records canonical object paths only: never URLs, query strings, headers, or contents.
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use cloud_log_storage::{ObjectKey, WriteBegin};
use reqwest::Url;
use sha2::{Digest, Sha256};

const MAX_RECORDS: usize = 20_000;

struct State {
    path: Option<PathBuf>,
    records: usize,
}

fn append(path: &std::path::Path, value: &serde_json::Value) {
    let Ok(mut line) = serde_json::to_vec(value) else {
        return;
    };
    line.push(b'\n');
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    if let Ok(mut file) = options.open(path) {
        let _ = file.write_all(&line);
    }
}

fn record(make: impl FnOnce() -> serde_json::Value) {
    static STATE: OnceLock<Mutex<State>> = OnceLock::new();
    let mut state = STATE
        .get_or_init(|| {
            Mutex::new(State {
                path: std::env::var_os("LASTDB_DIRECT_R2_TRACE_FILE")
                    .filter(|value| !value.is_empty())
                    .map(PathBuf::from),
                records: 0,
            })
        })
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let Some(path) = state.path.clone() else {
        return;
    };
    if state.records > MAX_RECORDS {
        return;
    }
    state.records += 1;
    if state.records > MAX_RECORDS {
        append(&path, &serde_json::json!({"version": 1, "truncated": true}));
        return;
    }
    append(&path, &make());
}

fn origin(url: &Url) -> String {
    url.origin().ascii_serialization()
}

pub(in crate::log_sync::direct_r2) fn read(source: &Url, object: &ObjectKey, bytes: &[u8]) {
    record(|| {
        serde_json::json!({
            "version": 1,
            "method": "GET",
            "object": object.as_str(),
            "origin": origin(source),
            "success": true,
            "bytes": bytes.len(),
            "blob_id": app_identity_crypto::hex_lower(&Sha256::digest(bytes)),
        })
    });
}

pub(in crate::log_sync::direct_r2) fn put(begin: &WriteBegin, url: &Url, success: bool) {
    record(|| {
        let object = begin
            .target
            .key(&begin.owner_locator)
            .ok()
            .map(|key| key.as_str().to_owned());
        serde_json::json!({
            "version": 1,
            "method": "PUT",
            "object": object,
            "origin": origin(url),
            "success": success,
            "bytes": begin.bytes,
            "blob_id": begin.blob_id,
        })
    });
}

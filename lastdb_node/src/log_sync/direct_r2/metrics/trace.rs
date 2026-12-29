//! Opt-in, value-free record of Direct Sync transfers for the live DEV proof.
//! Records object paths with a hashed owner locator: never URLs, query strings, headers, or contents.
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use cloud_log_storage::{ObjectKey, WriteBegin};
use reqwest::Url;
use sha2::{Digest, Sha256};

const MAX_RECORDS: usize = 20_000;

#[derive(serde::Serialize)]
struct Transfer {
    version: u8,
    method: &'static str,
    object: Option<String>,
    origin: String,
    success: bool,
    bytes: u64,
    blob_id: String,
}

/// Why a turn, an enrollment or the sync task failed. The daemon log keeps no message text.
#[derive(serde::Serialize)]
struct Failure<'a> {
    version: u8,
    stage: &'static str,
    failure: &'a str,
}

#[derive(serde::Serialize)]
struct Truncated {
    version: u8,
    truncated: bool,
}

struct State {
    path: Option<PathBuf>,
    records: usize,
}

fn append(path: &std::path::Path, value: &impl serde::Serialize) {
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

fn record<T: serde::Serialize>(make: impl FnOnce() -> T) {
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
        append(
            &path,
            &Truncated {
                version: 1,
                truncated: true,
            },
        );
        return;
    }
    append(&path, &make());
}

fn origin(url: &Url) -> String {
    url.origin().ascii_serialization()
}

/// The owner locator or per-snapshot prefix is part of the read capability, so the trace keeps
/// only its digest.
fn redacted_object(object: &ObjectKey) -> Option<String> {
    let mut parts: Vec<String> = object.as_str().split('/').map(str::to_owned).collect();
    if parts.len() < 5
        || parts[0] != "r2-sync"
        || parts[1] != "v1"
        || !matches!(parts[2].as_str(), "o" | "p")
    {
        return None;
    }
    parts[3] = app_identity_crypto::hex_lower(&Sha256::digest(parts[3].as_bytes()));
    Some(parts.join("/"))
}

pub(in crate::log_sync::direct_r2) fn failure(stage: &'static str, failure: &str) {
    record(|| Failure {
        version: 1,
        stage,
        failure,
    });
}

pub(in crate::log_sync::direct_r2) fn read(source: &Url, object: &ObjectKey, bytes: &[u8]) {
    record(|| Transfer {
        version: 1,
        method: "GET",
        object: redacted_object(object),
        origin: origin(source),
        success: true,
        bytes: bytes.len() as u64,
        blob_id: app_identity_crypto::hex_lower(&Sha256::digest(bytes)),
    });
}

pub(in crate::log_sync::direct_r2) fn put(begin: &WriteBegin, url: &Url, success: bool) {
    record(|| {
        let object = begin
            .target
            .key_at(&begin.owner_locator, begin.prefix.as_deref())
            .ok()
            .and_then(|key| redacted_object(&key));
        Transfer {
            version: 1,
            method: "PUT",
            object,
            origin: origin(url),
            success,
            bytes: begin.bytes,
            blob_id: begin.blob_id.clone(),
        }
    });
}

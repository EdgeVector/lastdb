//! Best-effort TTL sweep of expired `.upload` sidecars and 24-hour staged invite objects.

use std::fs;
use std::path::{Path, PathBuf};

use encrypted_mailbox::{split_object, ObjectAddress, MAX_INVITE_GRANT_MS};

use super::pending_upload::{mark_request_presigned, sweep_upload_file};
use super::store::{
    finish_request, read_store_file, remove_store_file, OWNER_DIR, REQUEST_DIR, RESPONSE_DIR,
};

/// Sweep expired `.upload` URLs (`now_ms >= expires_at_ms`) and staged
/// `mailbox-requests/` or `mailbox-joins/` objects past `issued_at_ms + MAX_INVITE_GRANT_MS`.
pub fn sweep_expired(home: &Path, now_ms: u64) {
    if now_ms == 0 {
        return;
    }
    sweep_owner_uploads(home, now_ms);
    sweep_requests(home, now_ms);
    sweep_responses(home, now_ms);
}

fn sweep_owner_uploads(home: &Path, now_ms: u64) {
    let dir = home.join(OWNER_DIR);
    for path in dir_paths(&dir) {
        let Some(name) = file_name_str(&path) else {
            continue;
        };
        let Some(stem) = name.strip_suffix(".upload") else {
            continue;
        };
        if ObjectAddress::parse(stem).is_err() || !is_regular_file(&dir.join(stem)) {
            let _ = remove_store_file(&path);
        } else {
            sweep_upload_file(&path, now_ms);
        }
    }
}

fn sweep_requests(home: &Path, now_ms: u64) {
    let dir = home.join(REQUEST_DIR);
    let paths = dir_paths(&dir);
    for path in &paths {
        let Some(name) = file_name_str(path) else {
            continue;
        };
        if name.contains('.') {
            continue;
        }
        if let Ok(address) = ObjectAddress::parse(name) {
            if sealed_object_expired(path, now_ms) {
                let _ = finish_request(home, &address);
            }
        }
    }
    for path in &paths {
        let Some(name) = file_name_str(path) else {
            continue;
        };
        if let Some(stem) = name.strip_suffix(".upload") {
            sweep_request_upload(home, &dir, path, stem, now_ms);
        } else if let Some(stem) = name.strip_suffix(".presigned") {
            if ObjectAddress::parse(stem).is_err() || !is_regular_file(&dir.join(stem)) {
                let _ = remove_store_file(path);
            }
        }
    }
}

fn sweep_request_upload(home: &Path, dir: &Path, path: &Path, stem: &str, now_ms: u64) {
    let Ok(address) = ObjectAddress::parse(stem) else {
        let _ = remove_store_file(path);
        return;
    };
    if !is_regular_file(&dir.join(stem)) {
        let _ = remove_store_file(path);
        return;
    }
    if !is_regular_file(&dir.join(format!("{stem}.presigned"))) {
        let _ = mark_request_presigned(home, &address, now_ms);
    }
    sweep_upload_file(path, now_ms);
}

fn sweep_responses(home: &Path, now_ms: u64) {
    let dir = home.join(RESPONSE_DIR);
    for path in dir_paths(&dir) {
        let Some(name) = file_name_str(&path) else {
            continue;
        };
        if name.contains('.') {
            continue;
        }
        if ObjectAddress::parse(name).is_ok() && sealed_object_expired(&path, now_ms) {
            let _ = remove_store_file(&path);
        }
    }
}

fn sealed_object_expired(path: &Path, now_ms: u64) -> bool {
    let bytes = match read_store_file(path) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return false,
        Err(error) => {
            tracing::warn!(
                target: "lastdb_node::mailbox",
                path = %path.display(),
                %error,
                "removing unreadable staged mailbox object"
            );
            return true;
        }
    };
    let Ok(sealed) = split_object(&bytes) else {
        tracing::warn!(
            target: "lastdb_node::mailbox",
            path = %path.display(),
            "removing malformed staged mailbox object"
        );
        return true;
    };
    let expires_at = sealed
        .header
        .issued_at_ms
        .get()
        .saturating_add(MAX_INVITE_GRANT_MS);
    now_ms >= expires_at
}

fn file_name_str(path: &Path) -> Option<&str> {
    path.file_name()?.to_str()
}

fn dir_paths(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut paths = Vec::new();
    for entry in entries.flatten() {
        paths.push(entry.path());
    }
    paths
}

fn is_regular_file(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| meta.is_file())
}

//! Route label for one completed request. Known routes are `'static`. An
//! unknown path is copied into a fixed buffer, truncated on a char boundary.
//! Also the caller and client of a request, and the slot of its error code.

use super::{Completed, CALL_CLIP, OTHER, OWNER, UNKNOWN};

#[derive(Clone, Copy)]
pub(crate) struct CallLabel {
    known: Option<&'static str>,
    buf: [u8; CALL_CLIP],
    len: u8,
}

impl CallLabel {
    pub(super) fn as_str(&self) -> &str {
        if let Some(path) = self.known {
            return path;
        }
        let end = usize::from(self.len);
        std::str::from_utf8(&self.buf[..end]).unwrap_or(OTHER)
    }

    /// The static route, when this label is not an unknown path.
    pub(super) fn known(&self) -> Option<&'static str> {
        self.known
    }

    pub(super) fn is_unknown(&self) -> bool {
        self.known.is_none()
    }

    fn from_static(path: &'static str) -> Self {
        Self {
            known: Some(path),
            buf: [0; CALL_CLIP],
            len: 0,
        }
    }

    fn from_path(path: &str) -> Self {
        let bytes = clip(path, CALL_CLIP).as_bytes();
        let mut buf = [0u8; CALL_CLIP];
        buf[..bytes.len()].copy_from_slice(bytes);
        Self {
            known: None,
            buf,
            len: bytes.len() as u8,
        }
    }
}

pub(crate) fn call_of(target: &str) -> CallLabel {
    let path = target.split(['?', '#']).next().unwrap_or("");
    known_path(path).map_or_else(|| CallLabel::from_path(path), CallLabel::from_static)
}

pub(super) fn clip(value: &str, max: usize) -> &str {
    if value.len() <= max {
        return value;
    }
    let mut end = 0;
    for (index, ch) in value.char_indices() {
        let next = index + ch.len_utf8();
        if next > max {
            break;
        }
        end = next;
    }
    &value[..end]
}

fn known_path(path: &str) -> Option<&'static str> {
    exact(path).or_else(|| placeholder(path))
}

fn exact(path: &str) -> Option<&'static str> {
    Some(match path {
        "/health" => "/health",
        "/api/version" => "/api/version",
        "/api/admin/shed" => "/api/admin/shed",
        "/api/apps/bind" => "/api/apps/bind",
        "/api/apps/declare-schema" => "/api/apps/declare-schema",
        "/api/apps/register" => "/api/apps/register",
        "/api/apps/unregister" => "/api/apps/unregister",
        "/api/backup/snapshot" => "/api/backup/snapshot",
        "/api/cloud/wake" => "/api/cloud/wake",
        "/api/databases" => "/api/databases",
        "/api/databases/accept" => "/api/databases/accept",
        "/api/db/alternate-index" => "/api/db/alternate-index",
        "/api/db/cleanup" => "/api/db/cleanup",
        "/api/db/delete-ledger" => "/api/db/delete-ledger",
        "/api/db/flush" => "/api/db/flush",
        "/api/db/native-status" => "/api/db/native-status",
        "/api/db/schema-retention" => "/api/db/schema-retention",
        "/api/db/schemas" => "/api/db/schemas",
        "/api/ops" => "/api/ops",
        "/api/schemas" => "/api/schemas",
        "/api/schemas/drop" => "/api/schemas/drop",
        "/api/schemas/seed-system" => "/api/schemas/seed-system",
        "/api/status" => "/api/status",
        "/api/system/auto-identity" => "/api/system/auto-identity",
        "/api/system/boot-identity" => "/api/system/boot-identity",
        "/api/system/prepare-stop" => "/api/system/prepare-stop",
        "/api/system/prepare-stop/cancel" => "/api/system/prepare-stop/cancel",
        "/v1/read" => "/v1/read",
        "/v1/write" => "/v1/write",
        "/v1/x/changes" => "/v1/x/changes",
        "/v1/x/databases" => "/v1/x/databases",
        "/v1/x/mailbox" => "/v1/x/mailbox",
        "/v1/x/app_bind" => "/v1/x/app_bind",
        _ => return None,
    })
}

fn placeholder(path: &str) -> Option<&'static str> {
    if let Some(name) = path.strip_prefix("/api/schema/") {
        if !name.is_empty() && !name.contains('/') {
            return Some("/api/schema/{schema}");
        }
    }
    let rest = path.strip_prefix("/api/databases/")?;
    let (id, suffix) = rest.split_once('/')?;
    if id.is_empty() {
        return None;
    }
    Some(match suffix {
        "share/link" => "/api/databases/{database}/share/link",
        "write/status" => "/api/databases/{database}/write/status",
        "schemas" => "/api/databases/{database}/schemas",
        "schemas/seed-system" => "/api/databases/{database}/schemas/seed-system",
        "schemas/drop" => "/api/databases/{database}/schemas/drop",
        "apps/declare-schema" => "/api/databases/{database}/apps/declare-schema",
        "admin/shed" => "/api/databases/{database}/admin/shed",
        "db/schemas" => "/api/databases/{database}/db/schemas",
        "db/flush" => "/api/databases/{database}/db/flush",
        "db/cleanup" => "/api/databases/{database}/db/cleanup",
        "db/native-status" => "/api/databases/{database}/db/native-status",
        "db/delete-ledger" => "/api/databases/{database}/db/delete-ledger",
        "db/schema-retention" => "/api/databases/{database}/db/schema-retention",
        "db/alternate-index" => "/api/databases/{database}/db/alternate-index",
        _ => schema_suffix(suffix)?,
    })
}

fn schema_suffix(suffix: &str) -> Option<&'static str> {
    let name = suffix.strip_prefix("schema/")?;
    (!name.is_empty() && !name.contains('/')).then_some("/api/databases/{database}/schema/{schema}")
}

pub(super) fn caller_of<'a>(done: &'a Completed<'a>) -> &'a str {
    if !done.apps {
        return OWNER;
    }
    non_empty_header(done.headers, lastdb_api::limits::headers::X_LASTDB_APP)
        .or_else(|| non_empty_header(done.headers, lastdb_api::limits::headers::X_LASTDB_CLIENT))
        .unwrap_or(UNKNOWN)
}

pub(super) fn client_of<'a>(done: &'a Completed<'a>) -> &'a str {
    header(done.headers, lastdb_api::limits::headers::X_LASTDB_CLIENT).map_or("", str::trim)
}

fn non_empty_header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    header(headers, name)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find_map(|(key, value)| key.eq_ignore_ascii_case(name).then_some(value.as_str()))
}

pub(super) const fn code_at(status: u16) -> usize {
    match status {
        400 | 422 => 0,
        401 | 403 => 1,
        404 => 2,
        409 => 3,
        413 => 4,
        423 | 429 | 503 => 5,
        405 => 6,
        _ => 7,
    }
}

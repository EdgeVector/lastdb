//! Allowlisted tracing fields kept on a Sentry fault event.
//!
//! `sentry_tracing`'s default mapper stores every field in `extra`. This crate
//! does not use that mapper. `event_from_tracing` builds a private event, and
//! `finalize` builds that event again from an allowlist, so a field is captured
//! only when both passes accept it. Accepted fields are tags, the same place as
//! `fault_code` and `fault_location`.
//!
//! A value outside the shapes below is omitted. Those shapes have no scheme, no
//! query string, and no percent-encoding, so a presigned URL or a credential
//! does not fit.

use std::collections::BTreeMap;

use sentry::protocol::Event;

const REASON: &str = "reason";
const OBJECT_KEY: &str = "object_key";
const ERROR_FIELD: &str = "error_field";
const ROUTE: &str = "route";
const STATUS_CODE: &str = "status_code";

const REASON_MAX: usize = 200;
const OBJECT_KEY_MAX: usize = 200;
const ERROR_FIELD_MAX: usize = 64;
const ROUTE_MAX: usize = 128;

#[derive(Default)]
pub(crate) struct Fields {
    tags: BTreeMap<String, String>,
}

impl Fields {
    pub(crate) fn record_str(&mut self, name: &str, value: &str) {
        let Some(clean) = sanitize(name, value.trim(), crate::fault::is_lambda_surface()) else {
            return;
        };
        self.tags.insert(name.to_owned(), clean);
    }

    pub(crate) fn record_i64(&mut self, name: &str, value: i64) {
        if name != STATUS_CODE {
            return;
        }
        let Ok(status) = u16::try_from(value) else {
            return;
        };
        self.insert_status(status);
    }

    pub(crate) fn record_u64(&mut self, name: &str, value: u64) {
        let Ok(value) = i64::try_from(value) else {
            return;
        };
        self.record_i64(name, value);
    }

    fn insert_status(&mut self, status: u16) {
        let Some(clean) = status_text(status) else {
            return;
        };
        self.tags.insert(STATUS_CODE.to_owned(), clean);
    }

    /// Copy accepted fields onto `event`.
    pub(crate) fn apply(self, event: &mut Event<'_>) {
        event.tags.extend(self.tags);
    }
}

/// Keep accepted tags from `src` when `finalize` rebuilds the event.
pub(crate) fn retain(src: &Event<'_>, out: &mut Event<'_>) {
    let allow_lambda_tags = crate::fault::is_lambda_surface();
    for (key, value) in &src.tags {
        let Some(clean) = sanitize(key, value.trim(), allow_lambda_tags) else {
            continue;
        };
        out.tags.insert(key.clone(), clean);
    }
}

fn sanitize(name: &str, value: &str, allow_lambda_tags: bool) -> Option<String> {
    match name {
        STATUS_CODE => status_code_text(value),
        REASON if allow_lambda_tags => bounded(value, REASON_MAX, reason_char),
        OBJECT_KEY if allow_lambda_tags => object_key(value),
        ERROR_FIELD if allow_lambda_tags => bounded(value, ERROR_FIELD_MAX, token_char),
        ROUTE if allow_lambda_tags => route(value),
        _ => None,
    }
}

fn bounded(value: &str, max: usize, char_ok: fn(u8) -> bool) -> Option<String> {
    if value.is_empty() || value.len() > max || !value.bytes().all(char_ok) {
        return None;
    }
    Some(value.to_owned())
}

fn reason_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b' ' | b':' | b'.' | b'_' | b'-')
}

fn token_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.')
}

fn object_key(value: &str) -> Option<String> {
    if value.is_empty() || value.len() > OBJECT_KEY_MAX || !object_key_shape(value) {
        return None;
    }
    Some(value.to_owned())
}

fn object_key_shape(value: &str) -> bool {
    let chars_ok = value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_' | b'.'));
    chars_ok
        && value
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
}

fn route(value: &str) -> Option<String> {
    if value == "$default" || value == "<unmatched>" {
        return Some(value.to_owned());
    }
    let path = route_path(value)?;
    if value.len() <= ROUTE_MAX && path.starts_with('/') && path.bytes().all(route_char) {
        Some(value.to_owned())
    } else {
        None
    }
}

fn route_path(value: &str) -> Option<&str> {
    value
        .strip_prefix("GET ")
        .or_else(|| value.strip_prefix("POST "))
        .or_else(|| value.strip_prefix("DELETE "))
}

fn route_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'-' | b'_' | b'{' | b'}' | b'+')
}

fn status_code_text(value: &str) -> Option<String> {
    status_text(value.parse().ok()?)
}

fn status_text(status: u16) -> Option<String> {
    if (100..600).contains(&status) {
        Some(status.to_string())
    } else {
        None
    }
}

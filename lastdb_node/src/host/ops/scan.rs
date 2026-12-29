//! Route label for one completed request. A contract route is labelled with its path
//! template from `lastdb_api::ROUTES`, which is `'static`. An
//! unknown path is copied into a fixed buffer, truncated on a char boundary.
//! Also the caller and client of a request, and the slot of its error code.

use super::{Completed, CALL_CLIP, OTHER, OWNER, UNKNOWN};
use lastdb_api::route::{ChangesRoute, ReadRoute, Route as _};

#[derive(Clone, Copy)]
pub(crate) struct CallLabel {
    known: Option<&'static lastdb_api::route::RouteInfo>,
    buf: [u8; CALL_CLIP],
    len: u8,
}

impl CallLabel {
    pub(crate) fn is_read(&self) -> bool {
        self.known
            .is_some_and(|info| matches!(info.path, ReadRoute::PATH | ChangesRoute::PATH))
    }

    pub(super) fn as_str(&self) -> &str {
        if let Some(route) = self.known {
            return route.path;
        }
        let end = usize::from(self.len);
        std::str::from_utf8(&self.buf[..end]).unwrap_or(OTHER)
    }

    /// The static route, when this label is not an unknown path.
    pub(super) fn known(&self) -> Option<&'static str> {
        self.known.map(|route| route.path)
    }

    /// The contract route of this label, when it is one.
    pub(super) fn route(&self) -> Option<&'static lastdb_api::route::RouteInfo> {
        self.known
    }

    pub(super) fn is_unknown(&self) -> bool {
        self.known.is_none()
    }

    fn from_route(route: &'static lastdb_api::route::RouteInfo) -> Self {
        Self {
            known: Some(route),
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
    known_route(path)
        .or_else(|| {
            lastdb_api::route::resolve_alias(path).and_then(|current| known_route(&current))
        })
        .map_or_else(|| CallLabel::from_path(path), CallLabel::from_route)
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

/// The contract route `path` names, from the contract's route list. A `{...}` segment of a
/// template matches any one nonempty segment.
fn known_route(path: &str) -> Option<&'static lastdb_api::route::RouteInfo> {
    lastdb_api::ROUTES
        .iter()
        .find(|route| matches_template(route.path, path))
}

fn matches_template(template: &str, path: &str) -> bool {
    let mut want = template.split('/');
    let mut got = path.split('/');
    loop {
        match (want.next(), got.next()) {
            (None, None) => return true,
            (Some(want), Some(got)) => {
                let placeholder = want.starts_with('{') && want.ends_with('}');
                if (placeholder && got.is_empty()) || (!placeholder && want != got) {
                    return false;
                }
            }
            _ => return false,
        }
    }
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
        _ => 6,
    }
}

//! The four functions the host page supplies. The request head and the answer head are
//! JSON; bodies are raw bytes. A negative result is an error: -1 could not connect,
//! -2 timed out, anything else failed in some other way.

use crate::error::{Error, Kind};

#[cfg(target_family = "wasm")]
#[link(wasm_import_module = "lastdb_host")]
extern "C" {
    fn http_open(head: *const u8, head_len: usize, body: *const u8, body_len: usize) -> i32;
    fn http_head(handle: i32, into: *mut u8, cap: usize) -> i32;
    fn http_read(handle: i32, into: *mut u8, cap: usize) -> i32;
    fn http_close(handle: i32);
}

// Off wasm there is no page. Every call reports that it could not connect.
#[cfg(not(target_family = "wasm"))]
unsafe fn http_open(_: *const u8, _: usize, _: *const u8, _: usize) -> i32 {
    -1
}
#[cfg(not(target_family = "wasm"))]
unsafe fn http_head(_: i32, _: *mut u8, _: usize) -> i32 {
    -1
}
#[cfg(not(target_family = "wasm"))]
unsafe fn http_read(_: i32, _: *mut u8, _: usize) -> i32 {
    -1
}
#[cfg(not(target_family = "wasm"))]
unsafe fn http_close(_: i32) {}

fn failure(code: i32, what: &str) -> Error {
    match code {
        -1 => Error::new(Kind::Connect, format!("{what}: could not connect")),
        -2 => Error::new(Kind::Timeout, format!("{what}: timed out")),
        _ => Error::new(
            Kind::Request,
            format!("{what}: the page reported error {code}"),
        ),
    }
}

/// Start a request. Returns the handle of its answer.
pub(crate) fn open(head: &[u8], body: &[u8]) -> Result<i32, Error> {
    // SAFETY: both slices are valid for their lengths for the whole call.
    let handle = unsafe { http_open(head.as_ptr(), head.len(), body.as_ptr(), body.len()) };
    if handle < 0 {
        return Err(failure(handle, "error sending request"));
    }
    Ok(handle)
}

/// The answer's head as JSON. The page says how many bytes it needs when `cap` is too small.
pub(crate) fn head(handle: i32) -> Result<Vec<u8>, Error> {
    let mut buf = vec![0u8; 4096];
    loop {
        // SAFETY: `buf` is valid for `buf.len()` bytes of writes.
        let n = unsafe { http_head(handle, buf.as_mut_ptr(), buf.len()) };
        if n < 0 {
            return Err(failure(n, "error reading the answer"));
        }
        let n = n as usize;
        if n <= buf.len() {
            buf.truncate(n);
            return Ok(buf);
        }
        buf.resize(n, 0);
    }
}

/// The next part of the answer's body. Empty at the end.
pub(crate) fn read(handle: i32, cap: usize) -> Result<Vec<u8>, Error> {
    let mut buf = vec![0u8; cap];
    // SAFETY: `buf` is valid for `buf.len()` bytes of writes.
    let n = unsafe { http_read(handle, buf.as_mut_ptr(), buf.len()) };
    if n < 0 {
        let mut error = failure(n, "error reading the answer body");
        if error.kind == Kind::Request {
            error.kind = Kind::Body;
        }
        return Err(error);
    }
    buf.truncate((n as usize).min(cap));
    Ok(buf)
}

pub(crate) fn close(handle: i32) {
    // SAFETY: the handle came from `http_open` and is closed once.
    unsafe { http_close(handle) }
}

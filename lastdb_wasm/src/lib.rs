//! The LastDB node as one WebAssembly module. A page calls three functions: `tab_alloc`,
//! `tab_call` and `tab_free`. A request is JSON with an `op`; a reply is JSON.

mod records;
mod request;
mod sharing;
mod social;

use std::sync::{Arc, Mutex, PoisonError};

use serde_json::{json, Value};

use request::Request;

/// The one node this page holds open.
static NODE: Mutex<Option<Arc<lastdb_ffi::Node>>> = Mutex::new(None);

/// Room for `len` bytes that the page fills with a request.
#[no_mangle]
pub extern "C" fn tab_alloc(len: usize) -> *mut u8 {
    let mut buf = Vec::<u8>::with_capacity(len.max(1));
    let ptr = buf.as_mut_ptr();
    std::mem::forget(buf);
    ptr
}

/// # Safety
/// `ptr` came from `tab_alloc(len)`, or from `tab_call` with `len` = 4 + the reply length.
#[no_mangle]
pub unsafe extern "C" fn tab_free(ptr: *mut u8, len: usize) {
    drop(Vec::from_raw_parts(ptr, 0, len.max(1)));
}

/// Run one request. The reply is its length (4 bytes, little endian) and then JSON:
/// `{"ok": value}` or `{"error": text}`.
///
/// # Safety
/// `ptr` points at `len` readable bytes.
#[no_mangle]
pub unsafe extern "C" fn tab_call(ptr: *const u8, len: usize) -> *mut u8 {
    let request = std::slice::from_raw_parts(ptr, len);
    let reply = match run(request) {
        Ok(value) => json!({ "ok": value }),
        Err(error) => json!({ "error": error }),
    };
    let text = reply.to_string().into_bytes();
    let out = tab_alloc(text.len() + 4);
    std::ptr::copy_nonoverlapping((text.len() as u32).to_le_bytes().as_ptr(), out, 4);
    std::ptr::copy_nonoverlapping(text.as_ptr(), out.add(4), text.len());
    out
}

fn held() -> std::sync::MutexGuard<'static, Option<Arc<lastdb_ffi::Node>>> {
    NODE.lock().unwrap_or_else(PoisonError::into_inner)
}

fn run(bytes: &[u8]) -> Result<Value, String> {
    let req = Request::parse(bytes)?;
    let op = req.text("op")?;
    match op.as_str() {
        "open" => open(&req),
        "open_direct" => open_direct(&req),
        "restore" => restore(&req),
        "restore_direct" => restore_direct(&req),
        "close" => close(),
        _ => {
            let node = held().clone().ok_or("no node is open")?;
            records::run(&node, &op, &req)
                .or_else(|| social::run(&node, &op, &req))
                .or_else(|| sharing::run(&node, &op, &req))
                .unwrap_or_else(|| Err(format!("unknown op {op}")))
        }
    }
}

/// Open a home. A node already open is closed first: a page has no file locks, so two open
/// nodes would write the same files. Fresh homes already use Direct Sync; pass the cloud
/// API or a loopback relay. For an explicit read origin, use [`open_direct`].
fn open(req: &Request) -> Result<Value, String> {
    close_held()?;
    let node = lastdb_ffi::Node::open(req.text("dir")?, req.optional("relay"))
        .map_err(|error| error.to_string())?;
    *held() = Some(node);
    Ok(json!(true))
}

/// Open a Direct Sync home with an explicit read origin (`read_origin`), matching
/// `lastdb_ffi::Node::open_direct_r2`. `relay` is the cloud API or a loopback relay.
fn open_direct(req: &Request) -> Result<Value, String> {
    close_held()?;
    let config = lastdb_ffi::DirectR2DevConfig {
        read_origin: req.text("read_origin")?,
    };
    let node = lastdb_ffi::Node::open_direct_r2(req.text("dir")?, req.optional("relay"), config)
        .map_err(|error| error.to_string())?;
    *held() = Some(node);
    Ok(json!(true))
}

fn restore(req: &Request) -> Result<Value, String> {
    lastdb_ffi::restore_from_recovery_phrase(
        req.text("phrase")?,
        &req.text("dir")?,
        &req.text("relay")?,
        &req.strings("databases"),
    )
    .map_err(|error| error.to_string())?;
    Ok(json!(true))
}

/// Restore through Direct Sync with an explicit read origin, matching
/// `lastdb_ffi::restore_from_recovery_phrase_direct_r2`.
fn restore_direct(req: &Request) -> Result<Value, String> {
    let config = lastdb_ffi::DirectR2DevConfig {
        read_origin: req.text("read_origin")?,
    };
    lastdb_ffi::restore_from_recovery_phrase_direct_r2(
        req.text("phrase")?,
        &req.text("dir")?,
        config,
    )
    .map_err(|error| error.to_string())?;
    Ok(json!(true))
}

fn close() -> Result<Value, String> {
    if held().is_none() {
        return Err("no node is open".into());
    }
    close_held()?;
    Ok(json!(true))
}

fn close_held() -> Result<(), String> {
    let node = held().take();
    match node {
        Some(node) => node.close().map_err(|error| error.to_string()),
        None => Ok(()),
    }
}

//! What the proof needs besides LastDB: a relay, addresses and turns.

use std::path::{Path, PathBuf};

use lastdb_ffi::Node;
use sha2::{Digest, Sha256};

use crate::{err, TURNS};

/// Run sync turns on `node` until `done` holds, at most [`TURNS`].
pub(crate) fn until(
    node: &Node,
    what: &str,
    mut done: impl FnMut() -> Result<bool, String>,
) -> Result<(), String> {
    for _ in 0..TURNS {
        node.sync(0).map_err(err)?;
        if done()? {
            return Ok(());
        }
    }
    Err(format!("not done after {TURNS} turns: {what}"))
}

pub(crate) fn drain(node: &Node) -> Result<(), String> {
    until(node, "the spool was acknowledged", || {
        Ok(!node.spool_pending().map_err(err)?)
    })
}

/// `SHA-256("people-invite-response-v1" ‖ 0x00 ‖ secret bytes)`, the spec's response address.
pub(crate) fn response_address(secret_hex: &str) -> String {
    let secret: Vec<u8> = (0..secret_hex.len())
        .step_by(2)
        .filter_map(|i| u8::from_str_radix(&secret_hex[i..i + 2], 16).ok())
        .collect();
    let mut digest = Sha256::new();
    digest.update(b"people-invite-response-v1");
    digest.update([0u8]);
    digest.update(&secret);
    hex(&digest.finalize())
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

pub(crate) fn path(root: &Path, name: &str) -> String {
    root.join(name).display().to_string()
}

pub(crate) fn start_relay(home: &Path) -> Result<std::net::SocketAddr, String> {
    std::fs::create_dir_all(home).map_err(err)?;
    let (ready, bound) = tokio::sync::oneshot::channel();
    let home = PathBuf::from(home);
    std::thread::spawn(move || {
        let Ok(rt) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return;
        };
        if let Err(error) = rt.block_on(reference_relay::serve_local_ready(home, 0, Some(ready))) {
            eprintln!("share_proof: relay stopped: {error}");
        }
    });
    bound
        .blocking_recv()
        .map_err(|_| "the relay did not bind".to_owned())
}

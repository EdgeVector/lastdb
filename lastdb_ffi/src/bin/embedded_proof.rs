//! Open an embedded node, put and list a record, force fall-behind, and
//! recover with in-process catch-up. The process image is not replaced.
//!
//! The relay reports its bound address on a channel. This program does not sleep.

use std::path::PathBuf;
use std::process::ExitCode;

use lastdb_ffi::{pairing_import, Node};

fn main() -> ExitCode {
    match prove() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("embedded_proof: {error}");
            ExitCode::from(1)
        }
    }
}

fn prove() -> Result<(), String> {
    let pid = std::process::id();
    let root = std::env::temp_dir().join(format!("lastdb-embedded-proof-{pid}"));
    let runs = root.join("exec-count");
    let prior = std::fs::read_to_string(&runs)
        .ok()
        .and_then(|text| text.trim().parse::<u32>().ok())
        .unwrap_or(0);
    if prior > 0 {
        return Err("the process was re-exec'd".into());
    }
    std::fs::create_dir_all(&root).map_err(|error| error.to_string())?;
    std::fs::write(&runs, b"1").map_err(|error| error.to_string())?;
    std::env::set_var("LASTDB_SUPPRESS_RECOVERY_PHRASE", "1");

    let relay_home = root.join("relay");
    let addr = start_relay(&relay_home)?;
    let node_home = root.join("node");
    let node = Node::open(
        node_home.display().to_string(),
        Some(format!("http://{addr}")),
    )
    .map_err(|error| error.to_string())?;

    let namespace = "social";
    let key = "post-1";
    let body = "shard-ok";
    node.put(namespace, key, body)
        .map_err(|error| error.to_string())?;
    let keys = node.list(namespace).map_err(|error| error.to_string())?;
    if keys != [key] {
        return Err(format!("list returned {keys:?}"));
    }
    node.sync_tick().map_err(|error| error.to_string())?;
    node.force_fall_behind()
        .map_err(|error| error.to_string())?;
    node.catch_up_in_process()
        .map_err(|error| error.to_string())?;
    let got = node
        .get(namespace, key)
        .map_err(|error| error.to_string())?;
    if got.as_deref() != Some(body) {
        return Err(format!("record after catch-up was {got:?}"));
    }
    if lastdb_node::soft_restart::requested() {
        return Err("the daemon re-exec flag was set".into());
    }
    if std::process::id() != pid {
        return Err("the process id changed".into());
    }
    let after = std::fs::read_to_string(&runs).map_err(|error| error.to_string())?;
    if after.trim() != "1" {
        return Err("the process image was replaced".into());
    }
    let paired = pairing_import(b"not-a-bundle".to_vec())
        .map_or_else(|error| error.to_string(), |()| String::new());
    if !paired.contains("pairing_import is not linked") {
        return Err(format!("pairing hook returned {paired:?}"));
    }
    drop(node);
    let _ = std::fs::remove_dir_all(&root);
    println!("embedded_proof: recovered in-process pid={pid}");
    Ok(())
}

fn start_relay(home: &std::path::Path) -> Result<std::net::SocketAddr, String> {
    std::fs::create_dir_all(home).map_err(|error| error.to_string())?;
    let (ready, bound) = tokio::sync::oneshot::channel();
    let home = PathBuf::from(home);
    std::thread::spawn(move || {
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(error) => {
                eprintln!("embedded_proof: relay runtime: {error}");
                return;
            }
        };
        if let Err(error) = rt.block_on(reference_relay::serve_local_ready(home, 0, Some(ready))) {
            eprintln!("embedded_proof: relay stopped: {error}");
        }
    });
    bound
        .blocking_recv()
        .map_err(|_| "the relay did not bind".to_owned())
}

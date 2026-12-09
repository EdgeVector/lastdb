//! A second device writes a record, publishes a snapshot, and sweeps the log.
//! The first device is behind that trim. In-process catch-up installs the
//! snapshot, and the other device's record is readable. The process image is
//! not replaced.
//!
//! The relay reports its bound address on a channel. This program does not sleep.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use lastdb_ffi::{pairing_import, Node};

fn main() -> ExitCode {
    // Restore and catch-up boot the store on the calling thread. The daemon
    // gives that work a 64 MiB stack. The process main thread is smaller.
    let started = std::thread::Builder::new()
        .name("embedded-proof".into())
        .stack_size(64 * 1024 * 1024)
        .spawn(prove);
    let result = match started {
        Ok(handle) => handle.join(),
        Err(error) => {
            eprintln!("embedded_proof: {error}");
            return ExitCode::from(1);
        }
    };
    match result {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(error)) => {
            eprintln!("embedded_proof: {error}");
            ExitCode::from(1)
        }
        Err(_) => {
            eprintln!("embedded_proof: the proof thread stopped");
            ExitCode::from(1)
        }
    }
}

struct Homes {
    root: PathBuf,
    relay: String,
    runs: PathBuf,
    pid: u32,
}

fn prove() -> Result<(), String> {
    let homes = prepare()?;
    let writer = Node::open(
        homes.root.join("writer").display().to_string(),
        Some(homes.relay.clone()),
    )
    .map_err(|error| error.to_string())?;
    let namespace = "social";
    let key = "from-writer";
    let body = "other-device";
    writer
        .put(namespace, "seed", "present")
        .map_err(|error| error.to_string())?;
    writer.sync_tick().map_err(|error| error.to_string())?;
    let peer_home = homes.root.join("peer");
    writer
        .restore_peer(&peer_home, &homes.relay)
        .map_err(|error| error.to_string())?;
    let peer =
        Node::open(peer_home.display().to_string(), None).map_err(|error| error.to_string())?;
    absent(&peer, namespace, key, "before the other device wrote")?;
    writer
        .put(namespace, key, body)
        .map_err(|error| error.to_string())?;
    writer
        .publish_snapshot_and_sweep()
        .map_err(|error| error.to_string())?;
    absent(&peer, namespace, key, "before catch-up")?;
    peer.catch_up_in_process()
        .map_err(|error| error.to_string())?;
    let got = peer
        .get(namespace, key)
        .map_err(|error| error.to_string())?;
    if got.as_deref() != Some(body) {
        return Err(format!(
            "the other writer's record after catch-up was {got:?}"
        ));
    }
    same_process(&homes)?;
    let paired = pairing_import(b"not-a-bundle".to_vec())
        .map_or_else(|error| error.to_string(), |()| String::new());
    if !paired.contains("pairing_import is not linked") {
        return Err(format!("pairing hook returned {paired:?}"));
    }
    drop(peer);
    drop(writer);
    let _ = std::fs::remove_dir_all(&homes.root);
    println!("embedded_proof: recovered in-process pid={}", homes.pid);
    Ok(())
}

fn absent(node: &Node, namespace: &str, key: &str, when: &str) -> Result<(), String> {
    let got = node
        .get(namespace, key)
        .map_err(|error| error.to_string())?;
    if got.is_some() {
        return Err(format!("the record was already readable {when}: {got:?}"));
    }
    Ok(())
}

fn prepare() -> Result<Homes, String> {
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
    let addr = start_relay(&root.join("relay"))?;
    Ok(Homes {
        root,
        relay: format!("http://{addr}"),
        runs,
        pid,
    })
}

fn same_process(homes: &Homes) -> Result<(), String> {
    if lastdb_node::soft_restart::requested() {
        return Err("the daemon re-exec flag was set".into());
    }
    if std::process::id() != homes.pid {
        return Err("the process id changed".into());
    }
    let after = std::fs::read_to_string(&homes.runs).map_err(|error| error.to_string())?;
    if after.trim() == "1" {
        Ok(())
    } else {
        Err("the process image was replaced".into())
    }
}

fn start_relay(home: &Path) -> Result<std::net::SocketAddr, String> {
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

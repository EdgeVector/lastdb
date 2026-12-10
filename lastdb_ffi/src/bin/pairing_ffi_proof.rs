//! Phone side of the pairing proof. Every call goes through `lastdb_ffi`.
//!
//! The process holds the node seed in memory after commit. It does not write
//! `identity.key` and it does not print the seed. The lines on stdin are the
//! proof's requests. This program does not sleep.

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Mutex;

use lastdb_ffi::{pairing_cancel, pairing_commit, pairing_poll, pairing_scan, pairing_start, Node};

fn main() -> ExitCode {
    let started = std::thread::Builder::new()
        .name("pairing-ffi-proof".into())
        .stack_size(64 * 1024 * 1024)
        .spawn(serve);
    match started {
        Ok(handle) => match handle.join() {
            Ok(Ok(())) => ExitCode::SUCCESS,
            Ok(Err(error)) => {
                eprintln!("pairing_ffi_proof: {error}");
                ExitCode::from(1)
            }
            Err(_) => {
                eprintln!("pairing_ffi_proof: the proof thread stopped");
                ExitCode::from(1)
            }
        },
        Err(error) => {
            eprintln!("pairing_ffi_proof: {error}");
            ExitCode::from(1)
        }
    }
}

fn serve() -> Result<(), String> {
    let seeds = Mutex::new(HashMap::<String, Vec<u8>>::new());
    let stdin = std::io::stdin();
    for line in stdin.lock().lines() {
        let line = line.map_err(|error| error.to_string())?;
        if line.is_empty() {
            continue;
        }
        if line == "quit" {
            return Ok(());
        }
        let reply = match dispatch(&line, &seeds) {
            Ok(text) => text,
            Err(error) => format!("err\t{error}"),
        };
        println!("{reply}");
        std::io::stdout()
            .flush()
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn dispatch(line: &str, seeds: &Mutex<HashMap<String, Vec<u8>>>) -> Result<String, String> {
    let mut parts = line.split('\t');
    let command = parts.next().unwrap_or("");
    match command {
        "start" => start(parts.next().ok_or("start needs a home")?),
        "scan" => scan(parts),
        "paired" => paired(parts, seeds),
        "poll" => poll(parts),
        "commit" => commit(parts, seeds),
        "read" => read(parts, seeds),
        "cancel" => cancel(parts.next().ok_or("cancel needs a home")?),
        other => Err(format!("unknown request {other}")),
    }
}

fn start(home: &str) -> Result<String, String> {
    let payload = pairing_start(home).map_err(|error| error.to_string())?;
    Ok(format!("ok\t{payload}"))
}

fn scan(mut parts: std::str::Split<'_, char>) -> Result<String, String> {
    let home = parts.next().ok_or("scan needs a home")?;
    let qr = parts.next().ok_or("scan needs a code")?;
    let scanned = pairing_scan(home, qr).map_err(|error| error.to_string())?;
    Ok(format!("ok\t{}\t{}", scanned.payload, scanned.fingerprint))
}

/// Open with `Node::open_paired` at the given end time, then read one record.
fn paired(
    mut parts: std::str::Split<'_, char>,
    seeds: &Mutex<HashMap<String, Vec<u8>>>,
) -> Result<String, String> {
    let home = parts.next().ok_or("paired needs a home")?;
    let relay = parts.next().ok_or("paired needs a relay")?;
    let expires: u64 = parts
        .next()
        .ok_or("paired needs an end time")?
        .parse()
        .map_err(|_| "the end time is not a number")?;
    let namespace = parts.next().ok_or("paired needs a namespace")?;
    let key = parts.next().ok_or("paired needs a key")?;
    let seed = seeds
        .lock()
        .map_err(|_| "the seed store was poisoned".to_owned())?
        .get(home)
        .cloned()
        .ok_or("this home has no seed from commit")?;
    let node = Node::open_paired(home.to_owned(), Some(relay.to_owned()), seed, expires)
        .map_err(|error| error.to_string())?;
    let body = synced_body(&node, namespace, key)?;
    node.close().map_err(|error| error.to_string())?;
    Ok(format!("ok\t{body}"))
}

fn poll(mut parts: std::str::Split<'_, char>) -> Result<String, String> {
    let home = parts.next().ok_or("poll needs a home")?;
    let payload = parts.next().ok_or("poll needs a payload")?;
    match pairing_poll(home, payload).map_err(|error| error.to_string())? {
        None => Ok("waiting".to_owned()),
        Some(preview) => Ok(format!(
            "ready\t{}\t{}\t{}",
            preview.fingerprint,
            preview.name,
            json_names(&preview.database_names)?
        )),
    }
}

fn commit(
    mut parts: std::str::Split<'_, char>,
    seeds: &Mutex<HashMap<String, Vec<u8>>>,
) -> Result<String, String> {
    let home = parts.next().ok_or("commit needs a home")?.to_owned();
    let payload = parts.next().ok_or("commit needs a payload")?;
    let fingerprint = parts.next().ok_or("commit needs a fingerprint")?;
    let imported =
        pairing_commit(&home, payload, fingerprint).map_err(|error| error.to_string())?;
    if imported.seed.len() != 32 {
        return Err("commit returned a seed that is not 32 bytes".into());
    }
    if PathBuf::from(&home).join("identity.key").exists() {
        return Err("commit wrote identity.key".into());
    }
    seeds
        .lock()
        .map_err(|_| "the seed store was poisoned".to_owned())?
        .insert(home, imported.seed);
    let expires = imported
        .expires_ms
        .map_or_else(|| "-".to_owned(), |ms| ms.to_string());
    Ok(format!(
        "ok\t{}\t{}\t{}\t{}",
        imported.device_id,
        imported.fingerprint,
        json_names(&imported.database_names)?,
        expires
    ))
}

fn read(
    mut parts: std::str::Split<'_, char>,
    seeds: &Mutex<HashMap<String, Vec<u8>>>,
) -> Result<String, String> {
    let home = parts.next().ok_or("read needs a home")?;
    let relay = parts.next().ok_or("read needs a relay")?;
    let namespace = parts.next().ok_or("read needs a namespace")?;
    let key = parts.next().ok_or("read needs a key")?;
    let seed = seeds
        .lock()
        .map_err(|_| "the seed store was poisoned".to_owned())?
        .get(home)
        .cloned()
        .ok_or("this home has no seed from commit")?;
    let node = Node::open_with_seed(home.to_owned(), Some(relay.to_owned()), seed)
        .map_err(|error| error.to_string())?;
    let body = synced_body(&node, namespace, key)?;
    Ok(format!("ok\t{body}"))
}

fn synced_body(node: &Node, namespace: &str, key: &str) -> Result<String, String> {
    // The schema arrives on the log. A read before that turn would create a
    // local schema, so the first reads wait until a few turns have run.
    for turn in 0..12 {
        node.sync_tick().map_err(|error| error.to_string())?;
        if turn < 3 {
            continue;
        }
        if let Some(body) = node
            .get(namespace, key)
            .map_err(|error| error.to_string())?
        {
            return Ok(body);
        }
    }
    Err("the personal record was not readable".into())
}

fn cancel(home: &str) -> Result<String, String> {
    pairing_cancel(home).map_err(|error| error.to_string())?;
    Ok("ok".to_owned())
}

fn json_names(names: &[String]) -> Result<String, String> {
    let mut out = String::from("[");
    for (index, name) in names.iter().enumerate() {
        if name
            .chars()
            .any(|c| c == '"' || c == '\\' || c.is_control())
        {
            return Err("a database name cannot be shown".into());
        }
        if index > 0 {
            out.push(',');
        }
        out.push('"');
        out.push_str(name);
        out.push('"');
    }
    out.push(']');
    Ok(out)
}

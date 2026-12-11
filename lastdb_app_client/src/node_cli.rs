//! The node's own facts, through the `lastdb` command. An owner-context caller outside the
//! macOS Seatbelt app sandbox that needs the node's status or its request counts runs the command
//! and reads its JSON. Inside the app sandbox, `<home>` and its owner socket are denied.

use std::env;
use std::io::Read;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use lastdb_api::{CliOpsJson, CliStatusJson};
use serde::de::DeserializeOwned;

use crate::error::{Error, Result};

/// `lastdb status --json` as the contract's [`CliStatusJson`]: the daemon, its build, the cloud
/// sync state, the databases, the upgrade state. `running` says whether a node answered.
/// Requires owner context outside the macOS Seatbelt app sandbox (`<home>` is denied to sandboxed apps).
///
/// # Errors
/// [`Error::Transport`] when the command cannot start, does not end in `timeout`, or prints no
/// JSON; [`Error::Unexpected`] when the JSON is not a [`CliStatusJson`].
pub fn node_status(timeout: Duration) -> Result<CliStatusJson> {
    run_json(&["status", "--json"], timeout)
}

/// `lastdb ops --json` as the contract's [`CliOpsJson`]: the requests the node completed since it
/// started, by caller and by schema (`calls`, `schemas`, `write_phases`).
/// Requires owner context outside the macOS Seatbelt app sandbox (`<home>` is denied to sandboxed apps).
///
/// # Errors
/// As [`node_status`]; the command also fails when no node is running.
pub fn node_ops(timeout: Duration) -> Result<CliOpsJson> {
    run_json(&["ops", "--json"], timeout)
}

/// Run `lastdb <args>` and parse its standard output as `T`. The command runs without the app
/// socket variable, so it finds the OWNER socket from the node home, not the app socket the
/// launcher gave this process. `~/.local/bin`, where installed commands live, is put on the PATH.
fn run_json<T: DeserializeOwned>(args: &[&str], timeout: Duration) -> Result<T> {
    let label = format!("lastdb {}", args.join(" "));
    let fail = |what: String| Error::Transport(format!("{label}: {what}"));
    let mut command = Command::new("lastdb");
    command
        .args(args)
        .env_remove("LASTDB_SOCKET_PATH")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(path) = command_path() {
        command.env("PATH", path);
    }
    let mut child = command
        .spawn()
        .map_err(|error| fail(format!("cannot start: {error}")))?;
    let out = child.stdout.take().map(drain);
    let err = child.stderr.take().map(drain);
    let started = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if started.elapsed() < timeout => thread::sleep(Duration::from_millis(20)),
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(fail(format!(
                    "did not end within {} ms",
                    timeout.as_millis()
                )));
            }
            Err(error) => return Err(fail(format!("cannot wait for it: {error}"))),
        }
    };
    let stdout = out.map_or_else(Vec::new, |reader| reader.join().unwrap_or_default());
    let stderr = err.map_or_else(Vec::new, |reader| reader.join().unwrap_or_default());
    serde_json::from_slice(&stdout).map_err(|error| {
        if error.is_data() {
            return Error::Unexpected(format!("{label}: not the contract type: {error}"));
        }
        let text = String::from_utf8_lossy(if stderr.is_empty() { &stdout } else { &stderr });
        fail(format!(
            "{status}, no JSON on stdout: {}",
            text.trim().chars().take(300).collect::<String>()
        ))
    })
}

fn command_path() -> Option<std::ffi::OsString> {
    let mut dirs: Vec<std::path::PathBuf> = env::var_os("PATH")
        .map(|old| env::split_paths(&old).collect())
        .unwrap_or_default();
    let mut fallbacks: Vec<std::path::PathBuf> = Vec::new();
    if let Some(home) = env::var_os("HOME") {
        fallbacks.push(std::path::PathBuf::from(home).join(".local/bin"));
    }
    fallbacks.push(std::path::PathBuf::from("/opt/homebrew/bin"));
    fallbacks.push(std::path::PathBuf::from("/usr/local/bin"));
    for candidate in fallbacks {
        if !dirs.contains(&candidate) {
            dirs.push(candidate);
        }
    }
    env::join_paths(dirs).ok()
}

fn drain(mut pipe: impl Read + Send + 'static) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = pipe.read_to_end(&mut bytes);
        bytes
    })
}

//! Relay probe: the checks of a relay that a real node cannot make.
//!
//! Real `lastdbd` nodes prove the product (`scripts/operations/shared_database_proof.py`,
//! `personal_database_proof.py`, `grant_renewal_proof.py`). A node never sends a forged entry, a
//! grant with no end, or a call from a key that holds no grant, so this binary sends them: it
//! builds raw signed entries with `mutation_log`, the node's own wire and signing code, and calls
//! the relay at `RELAY_URL`. It keeps no model of a database and no rule of which entries count.
//!
//! The blobs go up and come back through `relay_transfer`, the uploader and the downloader that
//! real nodes run, so the times and the tries it reports are those of the product.
//!
//! Steps: signed append and read-back with ~300 MiB of blobs (each phase under the time limit), a
//! grant that ends at its `until_ms` (403 after), member roles (403), never-granted calls (403), a
//! grant with a changed signature or no `until_ms` (400), a grant with `renew_until_ms` (stored),
//! forged entries handed to the node's `evaluate`, and the admission table (`admission.rs`): every
//! kind of caller tries every operation and the relay must answer as `mutation_log::admit` does,
//! the one rule both relays call, and the union of grants (`grant_union.rs`): grants that add
//! up, end and are renewed, and the entries a member may not deposit. It prints one JSON object as the last
//! stdout line. Progress goes to stderr. Exit 0 only when every step passed.
//!
//! Further steps are opt-in: `LASTDB_RELAY_PROBE_STREAMS=true` proves `log.streams`,
//! `LASTDB_RELAY_PROBE_BLOB_FILE_BYTES=<n>` proves a large file through the blob routes, and
//! `LASTDB_RELAY_PROBE_RELAY_BIN=<reference_relay>` proves the shared trim and the replacement of
//! a slow download connection and of a slow upload connection, each on a relay of its own.
//!
//! Afterwards the run deletes the blobs it uploaded (`cleanup.rs`), also when a step failed, and
//! reports it under `cleanup`. A failed cleanup fails the run without replacing the first error.
//! `LASTDB_RELAY_PROBE_CLEANUP=false` keeps the data (the reference_relay runs in CI).

mod admission;
mod blob_file;
mod blob_stream;
mod chain;
mod cleanup;
mod forge;
mod grant_union;
mod grants;
mod identity;
mod ledger;
mod readback;
mod relay;
mod slow_download;
mod slow_upload;
mod spawn;
mod streams;
mod transfer;
mod trim;
mod upload;

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

use clap::Parser;
use serde_json::{json, Value};

use identity::{new_device_id, Actor};
use ledger::Ledger;
use relay::RelayClient;
use upload::UploadPlan;

#[derive(Parser, Debug)]
#[command(name = "relay_probe")]
struct Cli {
    /// Relay origin (live DEV or local), set by the proof script.
    #[arg(long, env = "RELAY_URL")]
    relay_url: Option<String>,
    /// Total blob bytes to upload (default 300 MiB).
    #[arg(long, env = "LASTDB_RELAY_PROBE_TOTAL_BYTES", default_value_t = 300 * 1024 * 1024)]
    total_bytes: u64,
    /// Blobs transferred at once, 1..=8.
    #[arg(long, env = "LASTDB_RELAY_PROBE_CONCURRENCY", default_value_t = 4)]
    concurrency: usize,
    /// Each phase must finish under this many seconds.
    #[arg(long, env = "LASTDB_RELAY_PROBE_LIMIT_SECONDS", default_value_t = 60.0)]
    limit_seconds: f64,
    /// Also prove `log.streams` (steps `streams_*`). Off by default: one step appends beyond a
    /// gap, which a relay that enforces gapless appends refuses.
    #[arg(long, env = "LASTDB_RELAY_PROBE_STREAMS", action = clap::ArgAction::SetTrue)]
    streams: bool,
    /// Also put and get one generated file of this many bytes through the blob
    /// routes, from and to disk (step `blob_file_stream`). 0 skips it.
    #[arg(long, env = "LASTDB_RELAY_PROBE_BLOB_FILE_BYTES", default_value_t = 0)]
    blob_file_bytes: u64,
    /// Scratch directory (never `~/.lastdb`); removed on exit.
    #[arg(long, env = "LASTDB_RELAY_PROBE_WORK_DIR")]
    work_dir: Option<PathBuf>,
    /// Delete the blobs this run uploaded once the steps end (`cleanup.rs`). `false` keeps them.
    #[arg(long, env = "LASTDB_RELAY_PROBE_CLEANUP", default_value_t = true, action = clap::ArgAction::Set)]
    cleanup: bool,
    /// A `reference_relay` binary. With it the run also proves the shared trim (`trim.rs`) and the
    /// replacement of a slow download or upload connection (`slow_download.rs`,
    /// `slow_upload.rs`) on relay processes of its own.
    #[arg(long, env = "LASTDB_RELAY_PROBE_RELAY_BIN")]
    relay_bin: Option<PathBuf>,
    /// Dedicated LastDB socket for the shared-trim relay exercise.
    #[arg(long, requires = "relay_bin")]
    trim_lastdb_socket: Option<PathBuf>,
}

struct Outcome {
    ok: bool,
    report: Value,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(&cli).await {
        Ok(outcome) => {
            println!("{}", outcome.report);
            if outcome.ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Err(error) => {
            eprintln!("relay_probe: {error}");
            println!("{}", json!({ "ok": false, "error": error }));
            ExitCode::from(1)
        }
    }
}

async fn run(cli: &Cli) -> Result<Outcome, String> {
    let relay_url = cli
        .relay_url
        .as_deref()
        .filter(|url| !url.is_empty())
        .ok_or("RELAY_URL is not set")?;
    let work = cli.work_dir.clone().unwrap_or_else(|| {
        std::env::temp_dir().join(format!("lastdb-relay-probe-{}", std::process::id()))
    });
    if work.starts_with(home_lastdb()) {
        return Err("refusing a work dir under ~/.lastdb".into());
    }
    std::fs::create_dir_all(&work).map_err(|e| format!("work dir: {e}"))?;
    let http = relay::http_client()?;
    let ledger = Ledger::default();
    let proved = prove(cli, &http, relay_url, &work, &ledger).await;
    let _ = std::fs::remove_dir_all(&work);
    let cleanup = if cli.cleanup {
        Some(cleanup::run(&http, relay_url, &ledger).await)
    } else {
        None
    };
    Ok(finish(proved, cleanup))
}

/// The run's outcome with the cleanup report under `cleanup`. A step error stays in `error`; a
/// failed cleanup makes the run fail and fills `error` only when no step failed first.
fn finish(proved: Result<Outcome, String>, cleanup: Option<Value>) -> Outcome {
    let mut outcome = proved.unwrap_or_else(|error| {
        eprintln!("relay_probe: {error}");
        Outcome {
            ok: false,
            report: json!({ "ok": false, "error": error }),
        }
    });
    if let Some(report) = &cleanup {
        if report["ok"] != Value::Bool(true) {
            let why = report["error"].as_str().unwrap_or("no error given");
            eprintln!("relay_probe: cleanup failed: {why}");
            outcome.ok = false;
            outcome.report["ok"] = Value::Bool(false);
            if outcome.report["error"].is_null() {
                outcome.report["error"] = Value::String(format!("cleanup: {why}"));
            }
        }
    }
    outcome.report["cleanup"] = cleanup.unwrap_or_default();
    outcome
}

async fn prove(
    cli: &Cli,
    http: &reqwest::Client,
    relay_url: &str,
    work: &Path,
    ledger: &Ledger,
) -> Result<Outcome, String> {
    let concurrency = cli.concurrency.clamp(1, 8);
    let reader = Actor::generate();
    let up = upload::bootstrap(
        http,
        &UploadPlan {
            relay_url: relay_url.to_owned(),
            total_bytes: cli.total_bytes,
            concurrency,
            reader: reader.node_key,
            ledger: ledger.clone(),
        },
    )
    .await?;
    let bytes_uploaded: u64 = up.blobs.iter().map(|(_, bytes)| bytes).sum();
    eprintln!(
        "uploaded {} blobs, {bytes_uploaded} bytes in {:.3}s",
        up.blobs.len(),
        up.seconds
    );

    let started = Instant::now();
    let client = RelayClient::new(relay_url, http, &reader, up.database_id, new_device_id());
    let back = readback::read_back(&client, &up, concurrency, work).await?;
    let restore_seconds = started.elapsed().as_secs_f64();
    eprintln!(
        "read back {} streams and {} blobs in {restore_seconds:.3}s",
        back.streams.len(),
        up.blobs.len()
    );

    // The second publisher stream starts with a direct entry: the control of the forged ones.
    let birth = back.first(&up.root_device.to_hex())?;
    let first = back
        .streams
        .iter()
        .find(|(device, _)| **device != up.root_device.to_hex())
        .and_then(|(_, entries)| entries.first())
        .ok_or("the reader got no second publisher stream")?;
    forge::prove(birth, first)?;
    let admission = admission::prove(http, relay_url, ledger).await?;
    let grant_union = grant_union::prove(http, relay_url, ledger).await?;

    let (streams_steps, blob_file) = opt_in_steps(cli, http, relay_url, work, ledger).await?;
    let range_get = readback::range_get(&client, &up).await?;
    let (shared_trim, slow_download, slow_upload) = own_relay_steps(cli, http, work).await?;

    let limit = cli.limit_seconds;
    let (ok, error) = verdict(
        limit,
        up.seconds,
        restore_seconds,
        up.nongrantee_http_status,
    );
    Ok(Outcome {
        ok,
        report: json!({
            "ok": ok,
            "error": error,
            "upload_seconds": up.seconds,
            "restore_seconds": restore_seconds,
            "limit_seconds": limit,
            "bytes_uploaded": bytes_uploaded,
            "blobs": up.blobs.len(),
            "roles": ["read", "write", "submit"],
            "grant_end_ok": true,
            "ended_http_status": 403,
            "nongrantee_http_status": up.nongrantee_http_status,
            "tampered_grant_refused": true,
            "grant_without_end_refused": true,
            "renew_until_ms_accepted": true,
            "forged_entry_refused": true,
            "admission": admission,
            "grant_union": grant_union,
            "streams_read": back.streams.len(),
            "database_id": up.database_id.to_hex(),
            "streams_steps": streams_steps,
            "blobs_seconds": up.blobs_seconds,
            "blob_puts": up.blob_puts,
            "blob_gets_seconds": back.blobs_seconds,
            "blob_gets": back.blob_gets,
            "range_get": range_get,
            "slow_download": slow_download,
            "slow_upload": slow_upload,
            "blob_file_stream": blob_file,
            "shared_trim": shared_trim,
        }),
    })
}

/// Both phases under `limit` seconds and a 403 for the never-granted node; else why not.
fn verdict(limit: f64, upload: f64, restore: f64, nongrantee: u16) -> (bool, Option<String>) {
    if nongrantee != 403 {
        return (
            false,
            Some(format!(
                "nongrantee_http_status={nongrantee} (expected 403)"
            )),
        );
    }
    if upload < limit && restore < limit {
        (true, None)
    } else {
        (false, Some(format!("a phase took {limit}s or longer")))
    }
}

/// The steps on `reference_relay` processes of the probe's own (`--relay-bin`): the shared trim,
/// and the reports of the slow download and the slow upload step. All `None` without the option.
async fn own_relay_steps(
    cli: &Cli,
    http: &reqwest::Client,
    work: &Path,
) -> Result<(Option<bool>, Option<Value>, Option<Value>), String> {
    let Some(relay_bin) = cli.relay_bin.as_deref() else {
        return Ok((None, None, None));
    };
    trim::prove(http, relay_bin, work, cli.trim_lastdb_socket.as_deref()).await?;
    let slow_download = slow_download::prove(http, relay_bin, work).await?;
    // Last: it leaves this process with the verdict that its uplink is slow.
    let slow_upload = slow_upload::prove(http, relay_bin, work).await?;
    Ok((Some(true), Some(slow_download), Some(slow_upload)))
}

/// The opt-in steps: the step names of `log.streams`, and the large-file report.
async fn opt_in_steps(
    cli: &Cli,
    http: &reqwest::Client,
    relay_url: &str,
    work: &Path,
    ledger: &Ledger,
) -> Result<(Option<Vec<&'static str>>, Option<Value>), String> {
    let streams_steps = if cli.streams {
        Some(streams::prove(http, relay_url).await?)
    } else {
        None
    };
    let blob_file = if cli.blob_file_bytes > 0 {
        let r = blob_stream::prove(http, relay_url, work, cli.blob_file_bytes, ledger).await?;
        Some(json!({
            "bytes": r.bytes,
            "sha256": r.sha256,
            "put_seconds": r.put_seconds,
            "get_seconds": r.get_seconds,
            "refused_uploads": r.refused_uploads,
        }))
    } else {
        None
    };
    Ok((streams_steps, blob_file))
}

fn home_lastdb() -> PathBuf {
    let home = std::env::var_os("HOME").map_or_else(|| PathBuf::from("/"), PathBuf::from);
    home.join(".lastdb")
}

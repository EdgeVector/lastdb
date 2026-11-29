//! Live-relay bundle bootstrap and restore proof (`LASTDB_RELAY_E2E_BIN`).
//!
//! Against the relay at `RELAY_URL` it uploads ~300 MiB of synthetic records as
//! signed, encrypted bundles, restores them with stream discovery into a fresh
//! FoldDB, proves that a grant ends at its until_ms and never-granted 403s, and prints one JSON
//! object as the last stdout line. Progress goes to stderr. Exit 0 only when
//! both phases finish inside the time limit and nongrantee calls return 403.
//!
//! Two further steps are opt-in, so a relay that lacks them keeps passing:
//! `LASTDB_RELAY_E2E_STREAMS=true` proves `log.streams` and
//! `LASTDB_RELAY_E2E_BLOB_FILE_BYTES=<n>` proves a large file through the blob
//! routes.
//!
//! Afterwards the run deletes the blobs it uploaded (`cleanup.rs`), also when a step failed, and
//! reports it under `cleanup`. A failed cleanup fails the run without replacing the first error.
//! `LASTDB_RELAY_E2E_CLEANUP=false` keeps the data (the reference_relay runs in CI).

mod blob;
mod blob_file;
mod blob_stream;
mod chain;
mod cleanup;
mod grants;
mod identity;
mod ledger;
mod materialize;
mod relay;
mod restore;
mod streams;
mod transfer;
mod upload;

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

use clap::Parser;
use serde_json::{json, Value};

use blob::VALUE_TEXT_BYTES;
use identity::{new_device_id, Actor};
use ledger::Ledger;
use relay::RelayClient;
use upload::UploadPlan;

#[derive(Parser, Debug)]
#[command(name = "signed_history_relay_e2e")]
struct Cli {
    /// Relay origin (live DEV or local), set by the proof script.
    #[arg(long, env = "RELAY_URL")]
    relay_url: Option<String>,
    /// Total synthetic record text to upload (default 300 MiB).
    #[arg(long, env = "LASTDB_RELAY_E2E_TOTAL_BYTES", default_value_t = 300 * 1024 * 1024)]
    total_bytes: u64,
    /// Blobs transferred at once, 1..=8.
    #[arg(long, env = "LASTDB_RELAY_E2E_CONCURRENCY", default_value_t = 4)]
    concurrency: usize,
    /// Each phase must finish under this many seconds.
    #[arg(long, env = "LASTDB_RELAY_E2E_LIMIT_SECONDS", default_value_t = 60.0)]
    limit_seconds: f64,
    /// Also prove `log.streams` (steps `streams_*`). Off by default: a relay that
    /// does not implement the route yet would fail it.
    #[arg(long, env = "LASTDB_RELAY_E2E_STREAMS", action = clap::ArgAction::SetTrue)]
    streams: bool,
    /// Also put and get one generated file of this many bytes through the blob
    /// routes, from and to disk (step `blob_file_stream`). 0 skips it.
    #[arg(long, env = "LASTDB_RELAY_E2E_BLOB_FILE_BYTES", default_value_t = 0)]
    blob_file_bytes: u64,
    /// Scratch directory for the restored FoldDB (never `~/.lastdb`).
    #[arg(long, env = "LASTDB_RELAY_E2E_WORK_DIR")]
    work_dir: Option<PathBuf>,
    /// Delete the blobs this run uploaded once the steps end (`cleanup.rs`). `false` keeps them.
    #[arg(long, env = "LASTDB_RELAY_E2E_CLEANUP", default_value_t = true, action = clap::ArgAction::Set)]
    cleanup: bool,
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
            eprintln!("signed_history_relay_e2e: {error}");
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
        std::env::temp_dir().join(format!("lastdb-relay-e2e-{}", std::process::id()))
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
        eprintln!("signed_history_relay_e2e: {error}");
        Outcome {
            ok: false,
            report: json!({ "ok": false, "error": error }),
        }
    });
    if let Some(report) = &cleanup {
        if report["ok"] != Value::Bool(true) {
            let why = report["error"].as_str().unwrap_or("no error given");
            eprintln!("signed_history_relay_e2e: cleanup failed: {why}");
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
    eprintln!(
        "uploaded {} bundles, {} blob bytes in {:.3}s",
        up.bundles, up.blob_bytes, up.seconds
    );

    let started = Instant::now();
    let client = RelayClient::new(
        relay_url,
        http,
        &reader,
        up.invite.database_id,
        new_device_id(),
    );
    let restored = restore::restore(&client, &up.invite, concurrency).await?;
    let history_seconds = started.elapsed().as_secs_f64();
    let materialized = materialize::materialize(&work.join("store"), &restored.history).await?;
    let restore_seconds = started.elapsed().as_secs_f64();
    eprintln!(
        "restored {} streams, {} bundles, {} records in {restore_seconds:.3}s",
        restored.streams, restored.bundles, materialized.records
    );

    let expect = materialize::Expect {
        bulk: up.records,
        member: up.member,
        reader: reader.node_key,
    };
    materialize::verify(&materialized.store, &restored.history, &expect).await?;
    materialized
        .store
        .shutdown()
        .await
        .map_err(|e| e.to_string())?;
    if restored.bundles != up.bundles || materialized.records != up.records + 1 {
        return Err(format!(
            "restore saw {} bundles and {} records, upload wrote {} and {} plus the member's",
            restored.bundles, materialized.records, up.bundles, up.records
        ));
    }

    let (streams_steps, blob_file) = opt_in_steps(cli, http, relay_url, work, ledger).await?;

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
            "bytes_uploaded": up.blob_bytes,
            "record_text_bytes": up.records * VALUE_TEXT_BYTES,
            "records": up.records,
            "member_records": 1,
            "bundles": up.bundles,
            "roles": ["read", "write", "submit"],
            "grant_end_ok": true,
            "ended_http_status": 403,
            "nongrantee_http_status": up.nongrantee_http_status,
            "streams_discovered": restored.streams,
            "history_seconds": history_seconds,
            "materialize_seconds": restore_seconds - history_seconds,
            "generate_encrypt_cpu_seconds": up.cpu_seconds,
            "database_id": up.invite.database_id.to_hex(),
            "streams_steps": streams_steps,
            "blobs_seconds": up.blobs_seconds,
            "blob_puts": up.blob_puts,
            "blob_file_stream": blob_file,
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

//! `lastdbd` — the LastDB Mini semantic daemon and owner-socket server.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use lastdb_node::exec::UdsServer;
use lastdb_node::host::{self, Host};
use lastdb_node::lastdb_uds::{self, UdsSocket, UdsWorkerPool};
use lastdb_node::{cloud, jobs, log_sync};
use tokio::signal::unix::{signal, SignalKind};
use tokio::task::JoinHandle;
use tracing::Instrument;

#[derive(Parser, Debug)]
#[command(
    name = "lastdbd",
    about = "LastDB Mini semantic daemon: core DB + app-identity + signed database sync over the owner Unix socket",
    version = env!("FOLDDB_BUILD_VERSION")
)]
struct Cli {
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    socket_path: Option<PathBuf>,
    /// Print the node marker bytes this build opens, then exit. The updater
    /// reads them before it stops the running node.
    #[arg(long)]
    accepted_home_format: bool,
    /// Print the compiled storage contract as JSON, without opening a home.
    #[arg(long, conflicts_with = "accepted_home_format")]
    home_contract: bool,
}

fn spawn_background(
    rt: &tokio::runtime::Runtime,
    host: &Arc<Host>,
    stop: &Arc<AtomicBool>,
) -> Vec<(&'static str, JoinHandle<()>)> {
    let _g = rt.enter();
    let (sh, ss) = (Arc::clone(host), Arc::clone(stop));
    let sync = tokio::spawn(
        async move {
            if log_sync::spawn(sh, ss).await.is_err() {
                tracing::warn!(target: "lastdbd::log_sync", "log sync task stopped");
            }
        }
        .in_current_span(),
    );
    vec![
        (
            "ttl sweep",
            jobs::ttl_sweep::spawn_periodic(Arc::clone(host), Arc::clone(stop)),
        ),
        ("log sync", sync),
        (
            "ops history",
            jobs::ops_history::spawn_periodic(Arc::clone(host), Arc::clone(stop)),
        ),
    ]
}

fn finish_shutdown(
    rt: tokio::runtime::Runtime,
    home: &Path,
    host: &Arc<Host>,
    pool: &UdsWorkerPool,
    app_pool: &UdsWorkerPool,
    tasks: Vec<(&'static str, JoinHandle<()>)>,
    accept_err: Result<(), String>,
) -> Result<(), String> {
    let drain_bg = async {
        let mut errs = Vec::new();
        for (name, task) in tasks {
            if let Err(e) = task.await {
                errs.push(format!("{name} task failed: {e}"));
            }
        }
        errs.is_empty().then_some(()).ok_or_else(|| errs.join("; "))
    };
    let pool_err = pool
        .close_and_drain(Duration::from_secs(180))
        .err()
        .map(|e| format!("request handlers did not drain: {e}"));
    let app_pool_err = app_pool
        .close_and_drain(Duration::from_secs(180))
        .err()
        .map(|e| format!("app socket handlers did not drain: {e}"));
    let bg_err = match rt
        .block_on(async { tokio::time::timeout(Duration::from_secs(180), drain_bg).await })
    {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(e),
        Err(_) => Some("background writers did not drain within 180 seconds".to_string()),
    };
    // One loop closes every database of the node.
    let db_err = rt
        .block_on(host.shutdown_databases())
        .err()
        .map(|e| format!("database shutdown flush failed: {e}"));
    let errs: Vec<String> = [accept_err.err(), pool_err, app_pool_err, bg_err, db_err]
        .into_iter()
        .flatten()
        .collect();
    let res = if errs.is_empty() {
        host::write_shutdown_flush_receipt(home, std::process::id(), host.process_start_ts)
            .map_err(|e| format!("could not write shutdown flush proof: {e}"))
    } else {
        Err(format!(
            "shutdown did not prove a complete flush: {}",
            errs.join("; ")
        ))
    };
    rt.shutdown_timeout(Duration::from_secs(1));
    res?;
    println!("lastdbd: shutdown signal received, exiting");
    Ok(())
}

fn spawn_stop_signals(
    rt: &tokio::runtime::Runtime,
    stop: &Arc<AtomicBool>,
) -> Result<JoinHandle<()>, String> {
    let _guard = rt.enter();
    let mut term = signal(SignalKind::terminate())
        .map_err(|e| format!("failed to register signal handler: {e}"))?;
    let mut intr = signal(SignalKind::interrupt())
        .map_err(|e| format!("failed to register signal handler: {e}"))?;
    let stop = Arc::clone(stop);
    Ok(tokio::spawn(
        async move {
            tokio::select! {
                _ = term.recv() => {}
                _ = intr.recv() => {}
            }
            stop.store(true, Ordering::Release);
        }
        .in_current_span(),
    ))
}

/// A database that is behind what the relay kept catches up before anything is served.
/// The work runs on a runtime thread: its futures are too deep for the stack of the main one.
fn catch_up_at_start(rt: &tokio::runtime::Runtime, host: &Arc<Host>) -> Result<(), String> {
    let host = Arc::clone(host);
    let caught_up =
        rt.spawn(async move { log_sync::catch_up_at_start(&host).await }.in_current_span());
    rt.block_on(caught_up)
        .map_err(|error| format!("the catch-up at start stopped: {error}"))
}

/// Close every store of a host that serves nothing. It gives the folder of each one.
fn close_stores(rt: &tokio::runtime::Runtime, host: &Host) -> Result<Vec<PathBuf>, String> {
    let folders = host.store_folders();
    rt.block_on(host.shutdown_databases())
        .map_err(|error| format!("a store did not close: {error}"))?;
    Ok(folders)
}

/// Boot the host: every database of the home opens, with the one open. The line says how
/// many opened and how long it took.
fn boot(rt: &tokio::runtime::Runtime, home: &Path) -> Result<Arc<Host>, String> {
    let started = std::time::Instant::now();
    let host = Arc::new(rt.block_on(Host::boot(home))?);
    let (open, unavailable) = host.database_counts();
    println!(
        "lastdbd: opened {open} databases in {} ms",
        started.elapsed().as_millis()
    );
    // A database that did not open does not stop the node: it serves the others.
    for database in unavailable {
        println!(
            "lastdbd: database {} is unavailable: {}",
            database.id, database.error
        );
    }
    Ok(host)
}

fn serve_node(
    rt: tokio::runtime::Runtime,
    home: &Path,
    sock_path: Option<PathBuf>,
) -> Result<(), String> {
    let mut host = boot(&rt, home)?;
    catch_up_at_start(&rt, &host)?;
    // A snapshot installed beside a store moves in before that store opens. Nothing is served
    // yet, so nothing else holds a store: close every store, open them again, and adopt.
    while lastdb_node::snapshot_move::take_waiting() {
        let folders = close_stores(&rt, &host)?;
        drop(host);
        // A store lets go of its files when its last handle drops. No store opens again, and
        // no snapshot moves, while one is held: a new process holds none, so `main` runs the
        // program again, and that start moves the snapshot in.
        if !lastdb_node::snapshot_move::released(&folders) {
            println!("lastdbd: a closed store is still held");
            return if lastdb_node::soft_restart::request() {
                Ok(())
            } else {
                Err("a closed store is still held, and the node cannot restart in place".into())
            };
        }
        println!("lastdbd: every store closed; the start opens them again");
        host = boot(&rt, home)?;
        catch_up_at_start(&rt, &host)?;
    }
    if lastdb_node::soft_restart::requested() {
        // The start itself asked for a restart in place: close every store, and `main` runs
        // the program again.
        close_stores(&rt, &host)?;
        return Ok(());
    }
    let stop = Arc::new(AtomicBool::new(false));
    let target_sock = sock_path.unwrap_or_else(|| home.join(lastdb_uds::SOCKET_FILE_NAME));
    let app_sock = target_sock.with_file_name(lastdb_uds::APP_SOCKET_FILE_NAME);
    let socket = UdsSocket::bind_at(target_sock)
        .map_err(|e| format!("failed to bind socket in {}: {e}", home.display()))?;
    let app_socket = UdsSocket::bind_at(app_sock)
        .map_err(|e| format!("failed to bind app socket in {}: {e}", home.display()))?;
    let signal_task = spawn_stop_signals(&rt, &stop)?;
    println!("lastdbd serving the owner socket");
    let pool = UdsWorkerPool::from_env();
    let _ = host.uds_workers.set(pool.clone());
    let s = pool.snapshot();
    tracing::info!(
        workers = s.workers,
        queue_capacity = s.queue_capacity,
        "uds worker pool enabled"
    );
    let server = UdsServer::new(Arc::clone(&host), rt.handle().clone(), pool.clone());
    let tasks = spawn_background(&rt, &host, &stop);
    let app_server = server.for_apps();
    let app_pool = app_server.worker_pool();
    let _ = host.app_uds_workers.set(app_pool.clone());
    let app_snap = app_pool.snapshot();
    tracing::info!(
        workers = app_snap.workers,
        queue_capacity = app_snap.queue_capacity,
        "app socket worker pool enabled"
    );
    let app_stop = Arc::clone(&stop);
    let app_thread = std::thread::Builder::new()
        .name("lastdbd-app-socket".into())
        .spawn(move || {
            if let Err(error) = app_server.serve(&app_socket, &app_stop) {
                tracing::error!(error = %error, "app socket accept loop failed");
            }
        })
        .map_err(|e| format!("failed to start the app socket: {e}"))?;
    let accept_err = server.serve(&socket, &stop);
    stop.store(true, Ordering::Release);
    let _ = app_thread.join();
    signal_task.abort();
    finish_shutdown(rt, home, &host, &pool, &app_pool, tasks, accept_err)?;
    drop(server);
    drop(host);
    drop(socket);
    Ok(())
}

fn run() -> Result<(), String> {
    let _sentry = host::init_daemon_logging().map_err(|e| e.to_string())?;
    let cli = Cli::try_parse().unwrap_or_else(|e| {
        if matches!(
            e.kind(),
            clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
        ) {
            e.exit();
        }
        let _ = writeln!(std::io::stderr().lock(), "lastdbd: invalid_arguments");
        std::process::exit(2);
    });
    if cli.accepted_home_format || cli.home_contract {
        return print_home_format(cli.home_contract).map_err(|e| e.to_string());
    }
    let home = host::resolve_home(cli.data_dir)?;
    let warm = fold_db::resident::init_core_warm_bytes_from_env()?;
    if warm != fold_db::resident::DEFAULT_CORE_WARM_BYTES {
        eprintln!(
            "lastdbd: {}={warm} (default {})",
            fold_db::resident::CORE_WARM_BYTES_ENV,
            fold_db::resident::DEFAULT_CORE_WARM_BYTES
        );
    }
    if cli.socket_path.is_none() {
        lastdb_uds::preflight_data_dir(&home)
            .map_err(|e| format!("cannot serve from {}: {e}", home.display()))?;
    }
    let stack = fold_db::env_flag::var_or("RUST_MIN_STACK", 0usize).max(64 * 1024 * 1024);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(stack)
        .build()
        .map_err(|e| format!("tokio runtime construction failed: {e}"))?;
    cloud::pin_environment_from_home(&home);
    serve_node(rt, &home, cli.socket_path)
}

/// Both queries run before home resolution. The updater still receives the exact marker bytes.
fn print_home_format(json: bool) -> std::io::Result<()> {
    use fold_db::storage::disk_pack::{home_contract, RECORD_NODE_BYTES};
    let mut out = std::io::stdout().lock();
    out.write_all(if json {
        home_contract::DECLARATION.as_bytes()
    } else {
        RECORD_NODE_BYTES
    })?;
    out.flush()
}

fn main() -> std::process::ExitCode {
    let mut args = std::env::args_os().skip(1);
    if let Some(first) = args
        .next()
        .filter(|arg| arg == "--accepted-home-format" || arg == "--home-contract")
    {
        return if print_home_format(first == "--home-contract").is_ok() {
            std::process::ExitCode::SUCCESS
        } else {
            std::process::ExitCode::FAILURE
        };
    }
    observability::crash::install_private_panic_hook();
    lastdb_node::soft_restart::remember_program();
    let ran = run();
    // A node that found a database behind what the relay kept starts again in place, after its
    // clean stop: the start catches the database up before it serves.
    if lastdb_node::soft_restart::requested() {
        println!("lastdbd: restarting in place");
        let error = lastdb_node::soft_restart::exec();
        let _ = writeln!(std::io::stderr().lock(), "lastdbd: {error}");
        return std::process::ExitCode::FAILURE;
    }
    match ran {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(std::io::stderr().lock(), "lastdbd: {err}");
            let _ = writeln!(std::io::stderr().lock(), "lastdbd: daemon_failed");
            std::process::ExitCode::FAILURE
        }
    }
}

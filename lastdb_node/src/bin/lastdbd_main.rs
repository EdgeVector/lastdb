// `lastdbd` — the LastDB Mini semantic daemon and owner-socket server.
// Included from `src/main.rs` for the shipping daemon. The embedded feature
// does not include this file: that build has no Unix socket server.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use lastdb_node::exec::UdsServer;
use lastdb_node::host::{self, Host};
use lastdb_node::lastdb_uds::{self, UdsSocket, UdsWorkerPool};
use lastdb_node::{cloud, jobs, log_sync, shutdown};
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

/// Close the node inside ONE budget (`shutdown::BUDGET`, 45 s from the stop signal, under the 60 s
/// that launchd grants). The stages run in the same order as before, and the receipt is
/// written only when every stage succeeded and every database closed. A stage that is still
/// running when the budget ends is named in the error, and the node exits by itself.
fn finish_shutdown(
    rt: tokio::runtime::Runtime,
    home: &Path,
    host: &Arc<Host>,
    (pool, app_pool): (&UdsWorkerPool, &UdsWorkerPool),
    tasks: Vec<(&'static str, JoinHandle<()>)>,
    signal_task: &JoinHandle<()>,
    accept_err: Result<(), String>,
) -> Result<(), String> {
    let clock = shutdown::Clock::begin();
    let pool_err = shutdown::stage("request handlers drained", || {
        pool.close_and_drain(clock.before_close())
            .err()
            .map(|e| format!("request handlers did not drain: {e}"))
    });
    let app_pool_err = shutdown::stage("app socket handlers drained", || {
        app_pool
            .close_and_drain(clock.before_close())
            .err()
            .map(|e| format!("app socket handlers did not drain: {e}"))
    });
    let bg_err = shutdown::stage("background tasks stopped", || {
        rt.block_on(async {
            let mut errs = Vec::new();
            for (name, mut task) in tasks {
                match tokio::time::timeout(clock.before_close(), &mut task).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => errs.push(format!("{name} task failed: {e}")),
                    Err(_) => {
                        // It must not keep writing while the databases close.
                        task.abort();
                        errs.push(format!(
                            "{name} task did not stop inside the shutdown budget"
                        ));
                    }
                }
            }
            errs.is_empty().then_some(()).ok_or_else(|| errs.join("; "))
        })
        .err()
    });
    // One loop closes every database of the node.
    let db_err = shutdown::stage("databases closed", || {
        match rt.block_on(async {
            tokio::time::timeout(clock.remaining(), host.shutdown_databases()).await
        }) {
            Ok(Ok(())) => None,
            Ok(Err(e)) => Some(format!("database shutdown flush failed: {e}")),
            Err(_) => Some(
                "database shutdown flush did not finish inside the shutdown budget".to_string(),
            ),
        }
    });
    let errs: Vec<String> = [accept_err.err(), pool_err, app_pool_err, bg_err, db_err]
        .into_iter()
        .flatten()
        .collect();
    let res = if errs.is_empty() {
        shutdown::stage("receipt written", || {
            host::write_shutdown_flush_receipt(home, std::process::id(), host.process_start_ts)
                .map_err(|e| format!("could not write shutdown flush proof: {e}"))
        })
    } else {
        Err(format!(
            "shutdown did not prove a complete flush: {}",
            errs.join("; ")
        ))
    };
    signal_task.abort();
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
            shutdown::mark_stop_requested();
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

/// The owner socket under its old name, `folddb.sock`, for the one release after the rename.
/// An older `lastdb upgrade` probes the new daemon there, and older app builds that are not
/// launched with `LASTDB_SOCKET_PATH` connect there. A bind failure is logged and skipped.
fn bind_legacy_owner_socket(home: &Path) -> Option<UdsSocket> {
    let path = home.join(lastdb_uds::LEGACY_OWNER_SOCKET_FILE_NAME);
    match UdsSocket::bind_at(path.clone()) {
        Ok(socket) => Some(socket),
        Err(error) => {
            tracing::warn!(path = %path.display(), error = %error, "legacy owner socket not bound");
            None
        }
    }
}

fn combine_accept_errors(
    owner: Result<(), String>,
    app: std::thread::Result<Result<(), String>>,
) -> Result<(), String> {
    let app_err = match app {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(format!("app socket failed: {e}")),
        Err(_) => Some("app socket thread panicked".to_owned()),
    };
    match (owner.err(), app_err) {
        (None, None) => Ok(()),
        (Some(a), None) | (None, Some(a)) => Err(a),
        (Some(a), Some(b)) => Err(format!("{a}; {b}")),
    }
}

fn serve_node(
    rt: tokio::runtime::Runtime,
    home: &Path,
    sock_path: Option<PathBuf>,
) -> Result<(), String> {
    let home_lock = host::lock_home(home)?;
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
    let default_sock = sock_path.is_none();
    let target_sock = sock_path.unwrap_or_else(|| home.join(lastdb_uds::SOCKET_FILE_NAME));
    let app_sock = target_sock.with_file_name(lastdb_uds::APP_SOCKET_FILE_NAME);
    let socket = UdsSocket::bind_at(target_sock)
        .map_err(|e| format!("failed to bind socket in {}: {e}", home.display()))?;
    let app_socket = UdsSocket::bind_at(app_sock)
        .map_err(|e| format!("failed to bind app socket in {}: {e}", home.display()))?;
    let legacy_socket = if default_sock {
        bind_legacy_owner_socket(home)
    } else {
        None
    };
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
    let app_server = server.for_apps();
    let server = server.with_app_bindings(&app_server, Arc::clone(&stop));
    let tasks = spawn_background(&rt, &host, &stop);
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
            let res = app_server.serve(&app_socket, &app_stop);
            if let Err(error) = &res {
                tracing::error!(error = %error, "app socket accept loop failed");
                app_stop.store(true, Ordering::Release);
            }
            res
        })
        .map_err(|e| format!("failed to start the app socket: {e}"))?;
    let legacy_thread = match legacy_socket {
        Some(legacy_socket) => {
            let legacy_server = server.clone();
            let legacy_stop = Arc::clone(&stop);
            Some(
                std::thread::Builder::new()
                    .name("lastdbd-legacy-owner-socket".into())
                    .spawn(move || {
                        // A failure here only ends the old name; the owner socket keeps serving.
                        if let Err(error) = legacy_server.serve(&legacy_socket, &legacy_stop) {
                            tracing::warn!(error = %error, "legacy owner socket accept loop failed");
                        }
                        drop(legacy_socket);
                    })
                    .map_err(|e| format!("failed to start the legacy owner socket: {e}"))?,
            )
        }
        None => None,
    };
    let owner_err = server.serve(&socket, &stop);
    stop.store(true, Ordering::Release);
    if let Some(thread) = legacy_thread {
        let _ = thread.join();
    }
    let accept_err = combine_accept_errors(owner_err, app_thread.join());
    server.stop_app_bindings();
    shutdown::stage_since_stop("accept loops closed, since the stop signal");
    finish_shutdown(
        rt,
        home,
        &host,
        (&pool, &app_pool),
        tasks,
        &signal_task,
        accept_err,
    )?;
    drop(server);
    drop(host);
    drop(socket);
    drop(home_lock);
    Ok(())
}

fn run() -> Result<(), String> {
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
    if cli.accepted_home_format {
        return print_accepted_home_format().map_err(|e| e.to_string());
    }
    let home = host::resolve_home(cli.data_dir)?;
    let _sentry = host::init_daemon_logging(&home).map_err(|e| e.to_string())?;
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

/// `lastdbd --accepted-home-format`: print the exact node marker bytes this build
/// opens. `main` answers it as the first argument before logging, the home, any
/// lock and the environment are touched, so it works while another node serves
/// the home. `run` answers it in any other position, so the flag never boots a node.
fn print_accepted_home_format() -> std::io::Result<()> {
    let mut out = std::io::stdout().lock();
    out.write_all(fold_db::storage::disk_pack::RECORD_NODE_BYTES)?;
    out.flush()
}

fn main() -> std::process::ExitCode {
    if std::env::args_os()
        .nth(1)
        .is_some_and(|first| first == "--accepted-home-format")
    {
        return if print_accepted_home_format().is_ok() {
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
    if ran.is_ok() && lastdb_node::soft_restart::requested() && !shutdown::stop_requested() {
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

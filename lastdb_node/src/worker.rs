//! Tokio workers with the stack that opening a store needs.

use tracing::Instrument as _;

// A browser build takes every thread's stack from one shared memory that stops at 1 GiB.
const WORKER_STACK_BYTES: usize = if cfg!(target_os = "wasi") {
    8 * 1024 * 1024
} else {
    64 * 1024 * 1024
};
const WORKER_THREADS: usize = 2;

pub(crate) fn run_on_worker<F, T>(rt: &tokio::runtime::Runtime, future: F) -> Result<T, String>
where
    F: std::future::Future<Output = Result<T, String>> + Send + 'static,
    T: Send + 'static,
{
    rt.block_on(rt.spawn(future.in_current_span()))
        .map_err(|error| format!("embedded worker task failed: {error}"))?
}

fn stack_bytes() -> usize {
    fold_db::env_flag::var_or("RUST_MIN_STACK", 0usize).max(WORKER_STACK_BYTES)
}

/// Run `make`'s future on workers of its own, for a caller that may be the only thread of its
/// runtime. The thread that starts them has their stack: the future is built on it.
pub(crate) async fn run_apart<F, T>(make: impl FnOnce() -> F + Send + 'static) -> Result<T, String>
where
    F: std::future::Future<Output = Result<T, String>> + Send + 'static,
    T: Send + 'static,
{
    let (done, ended) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("lastdb-worker".to_owned())
        .stack_size(stack_bytes())
        .spawn(move || {
            let _ = done.send(runtime().and_then(|rt| run_on_worker(&rt, make())));
        })
        .map_err(|error| format!("a worker thread could not start: {error}"))?;
    ended
        .await
        .map_err(|_| "a worker thread stopped".to_owned())?
}

pub(crate) fn runtime() -> Result<tokio::runtime::Runtime, String> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .worker_threads(WORKER_THREADS)
        .thread_stack_size(stack_bytes());
    #[cfg(not(target_os = "wasi"))]
    builder.enable_all();
    // A browser has no sockets for the runtime to watch.
    #[cfg(target_os = "wasi")]
    builder.enable_time();
    builder
        .build()
        .map_err(|error| format!("tokio runtime construction failed: {error}"))
}

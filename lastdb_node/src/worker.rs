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

pub(crate) fn runtime() -> Result<tokio::runtime::Runtime, String> {
    let stack = fold_db::env_flag::var_or("RUST_MIN_STACK", 0usize).max(WORKER_STACK_BYTES);
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .worker_threads(WORKER_THREADS)
        .thread_stack_size(stack);
    #[cfg(not(target_os = "wasi"))]
    builder.enable_all();
    // A browser has no sockets for the runtime to watch.
    #[cfg(target_os = "wasi")]
    builder.enable_time();
    builder
        .build()
        .map_err(|error| format!("tokio runtime construction failed: {error}"))
}

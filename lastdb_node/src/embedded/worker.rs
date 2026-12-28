//! Tokio worker helpers shared by the embedded node.

use tracing::Instrument as _;

use super::{WORKER_STACK_BYTES, WORKER_THREADS};

pub(super) fn normalize_relay_url(relay_url: Option<String>) -> Result<Option<String>, String> {
    match relay_url {
        None => Ok(None),
        Some(raw) if raw.is_empty() => Ok(None),
        Some(raw) => crate::cloud::validate_relay_url(&raw).map(Some),
    }
}

pub(super) fn run_on_worker<F, T>(rt: &tokio::runtime::Runtime, future: F) -> Result<T, String>
where
    F: std::future::Future<Output = Result<T, String>> + Send + 'static,
    T: Send + 'static,
{
    rt.block_on(rt.spawn(future.in_current_span()))
        .map_err(|error| format!("embedded worker task failed: {error}"))?
}

pub(super) fn runtime() -> Result<tokio::runtime::Runtime, String> {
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

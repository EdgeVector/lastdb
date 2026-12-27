//! Benchmark only: measure one step of the relay path or of Direct Sync on synthetic homes.

use std::path::Path;

use lastdb_node::log_sync::direct_r2::compare;

const STACK: usize = 32 * 1024 * 1024;

async fn run(args: &[&str]) -> Result<serde_json::Value, String> {
    let number = |text: &str| text.parse::<usize>().map_err(|_| "not a number".to_owned());
    match args {
        ["export-base", home, out] => compare::export_base(Path::new(home), Path::new(out)).await,
        ["export-tail", home, out, relay, per_file] => {
            compare::export_tail(Path::new(home), Path::new(out), relay, number(per_file)?).await
        }
        ["restore-relay", home, relay] => compare::restore_relay(Path::new(home), relay).await,
        ["restore-direct", home, origin] => compare::restore_direct(Path::new(home), origin).await,
        ["pull-relay", home, relay] => compare::pull_relay(Path::new(home), relay).await,
        ["pull-direct", home, origin, relay] => {
            compare::pull_direct(Path::new(home), origin, relay).await
        }
        ["download", home, out, origin, at_once] => {
            compare::download(Path::new(home), Path::new(out), origin, number(at_once)?).await
        }
        _ => Err("unknown step".into()),
    }
}

fn start() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(STACK)
        .build()
        .map_err(|error| error.to_string())?;
    println!("{}", runtime.block_on(Box::pin(run(&args)))?);
    Ok(())
}

fn main() -> Result<(), String> {
    std::thread::Builder::new()
        .stack_size(STACK)
        .spawn(start)
        .map_err(|error| error.to_string())?
        .join()
        .map_err(|_| "the step panicked".to_owned())?
}

//! Offline by default. Only an explicit protected DEV publication creates clients.

fn run() -> Result<(), String> {
    if std::env::var("LASTDB_DIRECT_R2_PROOF").as_deref() != Ok("1")
        || std::env::var_os("LASTDB_RELAY_URL").is_some()
    {
        return Err("explicit offline direct R2 fixture opt-in is required".into());
    }
    let mut args = std::env::args_os().skip(1).peekable();
    let publish = args.next_if(|arg| arg == "--publish-first").is_some();
    let root = std::path::PathBuf::from(
        args.next()
            .ok_or("usage: direct_r2_genesis_proof <fresh-private-absolute-directory>")?,
    );
    if args.next().is_some() {
        return Err("usage: direct_r2_genesis_proof <fresh-private-absolute-directory>".into());
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "cannot initialize genesis proof runtime")?;
    runtime.block_on(async {
        if publish {
            let started = std::time::Instant::now();
            let fresh = tokio::time::timeout(
                std::time::Duration::from_secs(180),
                lastdb_node::log_sync::direct_r2::DevGenesisJournal::qualify_first_file(&root),
            )
            .await
            .map_err(|_| "DEV publication timed out, preserve the fixture")?
            .map_err(|_| "DEV publication unconfirmed, preserve the fixture")?;
            if !fresh {
                return Err("Reconciled DEV readback after interruption. Immediate visibility remains unproven.".into());
            }
            println!(
                "Confirmed DEV snapshot, first-file miss and readback in {} ms",
                started.elapsed().as_millis()
            );
            return Ok(());
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            lastdb_node::exec::stage_dev_genesis_fixture(&root),
        )
        .await
        .map_err(|_| "offline direct R2 fixture timed out")??;
        println!("Staged and reopened native direct R2 genesis journal");
        Ok(())
    })
}

fn main() -> std::process::ExitCode {
    if let Err(error) = run() {
        eprintln!("{error}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}

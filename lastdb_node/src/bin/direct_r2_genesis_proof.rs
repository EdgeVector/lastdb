//! Offline by default. Only an explicit protected DEV publication creates clients.

fn run() -> Result<(), String> {
    if std::env::var("LASTDB_DIRECT_R2_PROOF").as_deref() != Ok("1")
        || std::env::var_os("LASTDB_RELAY_URL").is_some()
    {
        return Err("explicit offline direct R2 fixture opt-in is required".into());
    }
    let mut args = std::env::args_os().skip(1).peekable();
    let prepare = args.next_if(|arg| arg == "--prepare-creation").is_some();
    let exchange = args.next_if(|arg| arg == "--exchange").is_some();
    let checkpoint = args.next_if(|arg| arg == "--exchange-checkpoint").is_some();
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
        let modes = [prepare, exchange, checkpoint, publish];
        if modes.into_iter().filter(|flag| *flag).count() > 1 {
            return Err("select one DEV operation".into());
        }
        if prepare {
            tokio::time::timeout(
                std::time::Duration::from_secs(30),
                lastdb_node::log_sync::direct_r2::DevGenesisJournal::prepare_creation(&root),
            )
            .await
            .map_err(|_| "DEV creation preparation timed out")?
            .map_err(|_| "DEV creation preparation failed")?;
            println!("Prepared one private DEV creation request offline");
            return Ok(());
        }
        if exchange || checkpoint {
            let started = std::time::Instant::now();
            let run = Box::pin(lastdb_node::exec::run_dev_exchange(&root, checkpoint));
            let (requests, metrics) = tokio::time::timeout(
                std::time::Duration::from_secs(420),
                lastdb_node::log_sync::direct_r2::measure_exchange(run),
            )
            .await
            .map_err(|_| "DEV exchange timed out, preserve the fixture")?
            .map_err(|_| "DEV exchange unconfirmed, preserve the fixture")?;
            if checkpoint {
                println!("Verified snapshot 2 after A/1 and B/1, fresh restore replayed only A/2");
            }
            println!("Verified two writers, three files, fresh restore and record convergence in {} ms, {requests} final restore tail requests. {metrics}", started.elapsed().as_millis());
            return Ok(());
        }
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

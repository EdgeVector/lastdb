//! Offline native genesis rehearsal. Never creates a cloud client.

fn run() -> Result<(), String> {
    if std::env::var("LASTDB_DIRECT_R2_PROOF").as_deref() != Ok("1")
        || std::env::var_os("LASTDB_RELAY_URL").is_some()
    {
        return Err("explicit offline direct R2 fixture opt-in is required".into());
    }
    let mut args = std::env::args_os().skip(1);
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
        let database = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            lastdb_node::log_sync::direct_r2::stage_dev_genesis_fixture(&root),
        )
        .await
        .map_err(|_| "offline direct R2 fixture timed out")??;
        println!("Staged and reopened native direct R2 genesis journal for database {database}");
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

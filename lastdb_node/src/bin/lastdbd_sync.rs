#[derive(Parser, Debug)]
#[command(
    name = "lastdbd",
    about = "LastDB Mini semantic daemon: core DB + app-identity + signed database sync over the owner Unix socket",
    version = env!("FOLDDB_BUILD_VERSION")
)]
struct Cli {
    /// Stage one disposable DEV writer in a new directory and wait for approval.
    #[cfg(feature = "direct-r2-dev")]
    #[arg(long, conflicts_with_all = ["data_dir", "socket_path", "accepted_home_format"])]
    direct_r2_dev: Option<PathBuf>,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    socket_path: Option<PathBuf>,
    /// Print the node marker bytes this build opens, then exit. The updater
    /// reads them before it stops the running node.
    #[arg(long)]
    accepted_home_format: bool,
}

/// Open every database of the home. The marker of its transport is written first, because each
/// store reads it when it opens. A home with no account, or with one that does not answer,
/// serves too: the sync task waits for its connection.
fn open_home(rt: &tokio::runtime::Runtime, home: &Path) -> Result<Arc<Host>, String> {
    log_sync::direct_r2::auto::enable(home, None)?;
    log_sync::direct_r2::auto::validate(home, None)?;
    boot(rt, home)
}

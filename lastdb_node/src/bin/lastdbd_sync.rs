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
    /// Direct R2 for this home. Fresh enrolled DEV homes may mark here; marked homes resume.
    #[cfg(feature = "direct-r2-dev")]
    #[arg(long, requires = "data_dir", value_parser=["r2"], conflicts_with_all=["direct_r2_dev","accepted_home_format"])]
    sync_mode: Option<String>,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    socket_path: Option<PathBuf>,
    /// Print the node marker bytes this build opens, then exit. The updater
    /// reads them before it stops the running node.
    #[arg(long)]
    accepted_home_format: bool,
}

enum SyncMode {
    Relay,
    #[cfg(feature = "direct-r2-dev")]
    Direct,
    #[cfg(feature = "direct-r2-dev")]
    Automatic,
}

impl Cli {
    fn selected_mode(&self) -> SyncMode {
        #[cfg(feature = "direct-r2-dev")]
        if self.sync_mode.is_some() {
            return SyncMode::Direct;
        }
        #[cfg(feature = "direct-r2-dev")]
        {
            SyncMode::Automatic
        }
        #[cfg(not(feature = "direct-r2-dev"))]
        {
            SyncMode::Relay
        }
    }
}

#[cfg(feature = "direct-r2-dev")]
fn relay_override() -> bool {
    [
        "LASTDB_RELAY_URL",
        "LASTDB_PROD_RELAY_URL",
        "LASTDB_DEV_LOCAL_RELAY",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some())
}

#[cfg(feature = "direct-r2-dev")]
fn absent(home: &Path, name: &str) -> Result<bool, String> {
    match home.join(name).symlink_metadata() {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(_) => Err("cannot inspect the home transport state".into()),
    }
}

#[cfg(feature = "direct-r2-dev")]
fn automatic_mode(home: &Path) -> Result<SyncMode, String> {
    // A previously marked home retains its original transport and spool.
    if !absent(home, host::R2_MODE)? {
        log_sync::direct_r2::auto::prepare_marked_environment(home);
        return Ok(SyncMode::Direct);
    }
    // Fresh DEV homes mark for direct R2 before boot. Existing classic-relay
    // homes and ineligible builds stay on the relay.
    if !relay_override() && log_sync::direct_r2::auto::enable(home, None)? {
        return Ok(SyncMode::Direct);
    }
    Ok(SyncMode::Relay)
}

enum SyncTask {
    Relay,
    #[cfg(feature = "direct-r2-dev")]
    Direct(Box<log_sync::direct_r2::DevSupervisor>),
    #[cfg(feature = "direct-r2-dev")]
    PendingDirect,
}

impl SyncMode {
    fn open(
        self,
        rt: &tokio::runtime::Runtime,
        home: &Path,
    ) -> Result<Option<(Arc<Host>, SyncTask)>, String> {
        match self {
            #[cfg(feature = "direct-r2-dev")]
            Self::Automatic => automatic_mode(home)?.open(rt, home),
            Self::Relay => {
                if !matches!(home.join(host::R2_MODE).symlink_metadata(), Err(e) if e.kind()==std::io::ErrorKind::NotFound)
                {
                    return Err("direct R2 home requires --sync-mode r2".into());
                }
                Ok(open_caught_up(rt, home)?.map(|h| (h, SyncTask::Relay)))
            }
            #[cfg(feature = "direct-r2-dev")]
            Self::Direct => {
                if relay_override() {
                    return Err("direct R2 homes cannot use a relay override".into());
                }
                log_sync::direct_r2::auto::enable(home, None)?;
                log_sync::direct_r2::auto::validate(home, None)?;
                log_sync::direct_r2::dev_read_origin()?;
                let host = boot(rt, home)?;
                if matches!(
                    home.join(cloud::CLOUD_CREDENTIALS_FILE).symlink_metadata(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound
                ) {
                    let waiting = Arc::clone(&host);
                    let staged = rt.spawn(
                        async move {
                            log_sync::direct_r2::auto::prepare_unenrolled(&waiting).await;
                        }
                        .in_current_span(),
                    );
                    if rt.block_on(staged).is_err() {
                        close_stores(rt, &host)?;
                        return Err("direct R2 first snapshot worker stopped".into());
                    }
                    return Ok(Some((host, SyncTask::PendingDirect)));
                }
                let prepared = prepare_direct(rt, Arc::clone(&host));
                match prepared {
                    Ok(driver) => Ok(Some((host, SyncTask::Direct(Box::new(driver))))),
                    Err(error) => {
                        close_stores(rt, &host)?;
                        Err(error)
                    }
                }
            }
        }
    }
}

// As with relay catch-up, construct and poll the deep database replay future
// on a runtime worker. Only the join handle fits safely on the Mac main stack.
#[cfg(feature = "direct-r2-dev")]
fn prepare_direct(
    rt: &tokio::runtime::Runtime,
    host: Arc<Host>,
) -> Result<log_sync::direct_r2::DevSupervisor, String> {
    let task = rt.spawn(
        async move {
            let startup = Box::pin(log_sync::direct_r2::start_node(&host));
            tokio::time::timeout(Duration::from_secs(600), startup)
                .await
                .map_err(|_| "direct R2 enrollment timed out".to_owned())?
        }
        .in_current_span(),
    );
    rt.block_on(task)
        .map_err(|_| "direct R2 enrollment worker stopped".to_owned())?
}

impl SyncTask {
    async fn run(self, host: Arc<Host>, stop: Arc<AtomicBool>) {
        match self {
            Self::Relay => {
                if log_sync::spawn(host, stop).await.is_err() {
                    tracing::warn!(target: "lastdbd::log_sync", "log sync task stopped");
                }
            }
            #[cfg(feature = "direct-r2-dev")]
            Self::PendingDirect => {
                if Box::pin(log_sync::direct_r2::auto::run_pending(
                    host,
                    Arc::clone(&stop),
                ))
                .await
                .is_err()
                {
                    tracing::warn!(target: "lastdbd::log_sync", "direct R2 sync stopped with pending work retained");
                    stop.store(true, Ordering::Release);
                }
            }
            #[cfg(feature = "direct-r2-dev")]
            Self::Direct(driver) => {
                if Box::pin(log_sync::direct_r2::run_node(
                    host,
                    Arc::clone(&stop),
                    *driver,
                ))
                .await
                .is_err()
                {
                    tracing::warn!(target: "lastdbd::log_sync", "direct R2 sync stopped with pending work retained");
                    stop.store(true, Ordering::Release);
                }
            }
        }
    }
}

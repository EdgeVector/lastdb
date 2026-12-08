//! Lazily bind app sockets to a database on the existing app worker pool.

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

use fold_db::access::AccessContext;
use lastdb_api::{AppBindReply, AppBindRequest};

use super::{app_api, app_data, reply, UdsServer};
use crate::host::app_grants::{AppGrant, AppGrants};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::UdsSocket;

const MAX_BINDINGS: usize = 256;

type ListenerKey = (String, Option<Arc<str>>, PathBuf, Option<String>);

pub(super) struct ActiveBinding<'a>(&'a AtomicUsize);

impl Drop for ActiveBinding<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

pub(super) struct AppBinding {
    app: String,
    pub(super) database: Option<Arc<str>>,
    base_data: PathBuf,
    data: PathBuf,
    in_flight: AtomicUsize,
}

impl AppBinding {
    pub(super) fn new(
        app: String,
        database: Option<Arc<str>>,
        base_data: PathBuf,
        data: PathBuf,
    ) -> Self {
        Self {
            app,
            database,
            base_data,
            data,
            in_flight: AtomicUsize::new(0),
        }
    }

    pub(super) fn enter(&self) -> ActiveBinding<'_> {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
        ActiveBinding(&self.in_flight)
    }

    fn is_idle(&self) -> bool {
        self.in_flight.load(Ordering::Acquire) == 0
    }

    pub(super) fn app_id(&self) -> &str {
        &self.app
    }

    pub(super) fn has_active_grant(&self, grants: &AppGrants) -> bool {
        grants
            .get(&self.app)
            .is_some_and(|grant| self.grant(&grant).is_ok())
    }

    pub(super) fn grant(&self, grant: &AppGrant) -> Result<AppGrant, reply::HostError> {
        if grant.app != self.app || grant.data_dir.as_ref() != Some(&self.base_data) {
            return Err(reply::HostError::new(
                403,
                "this socket uses a different app grant",
            ));
        }
        let mut scoped = AppGrant::clone(grant);
        scoped.data_dir = Some(self.data.clone());
        Ok(scoped)
    }
}

pub(super) struct AppBindings {
    server: UdsServer,
    stop: Arc<AtomicBool>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    directory: Option<PathBuf>,
    launcher_dirs: BTreeSet<PathBuf>,
    next_id: u64,
    listeners: BTreeMap<ListenerKey, Listener>,
}

struct Listener {
    id: u64,
    socket: PathBuf,
    data: PathBuf,
    caller: Option<String>,
    binding: Arc<AppBinding>,
    stop: Arc<AtomicBool>,
    thread: JoinHandle<()>,
}

impl Drop for State {
    fn drop(&mut self) {
        let listeners: Vec<Listener> = std::mem::take(&mut self.listeners).into_values().collect();
        stop_and_join_listeners(listeners);
        if let Some(directory) = self.directory.take() {
            let _ = std::fs::remove_dir(directory);
        }
        for directory in std::mem::take(&mut self.launcher_dirs) {
            let _ = std::fs::remove_dir(directory);
        }
    }
}

fn stop_and_join_listeners(listeners: Vec<Listener>) {
    for listener in &listeners {
        listener.stop.store(true, Ordering::Release);
    }
    for listener in listeners {
        let _ = listener.thread.join();
    }
}

impl AppBindings {
    pub(super) fn new(server: UdsServer, stop: Arc<AtomicBool>) -> Self {
        Self {
            server,
            stop,
            state: Mutex::new(State::default()),
        }
    }

    pub(super) fn reap_stale_before_bind(
        &self,
        grants: &AppGrants,
        app: &str,
        base: &Path,
        caller: Option<&str>,
        launcher_dir: Option<&str>,
    ) {
        let (evicted, touched_dirs) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let at_capacity = state.listeners.len() >= MAX_BINDINGS;
            let mut keys: Vec<_> = state
                .listeners
                .keys()
                .filter(|(bound_app, _, entry_base, _)| {
                    (bound_app == app && entry_base.as_path() != base)
                        || (at_capacity
                            && grants.get(bound_app).is_none_or(|g| {
                                g.data_dir.as_deref() != Some(entry_base.as_path())
                            }))
                })
                .cloned()
                .collect();
            if state.listeners.len().saturating_sub(keys.len()) >= MAX_BINDINGS {
                if let Some(victim) = state
                    .listeners
                    .iter()
                    .filter(|(k, l)| l.binding.is_idle() && !keys.contains(*k))
                    .min_by_key(|(k, l)| {
                        let tier = super::app_bindings_ext::eviction_tier(
                            k.3.as_deref(),
                            l.caller.as_deref(),
                            caller,
                            launcher_dir,
                        );
                        (tier, l.id)
                    })
                    .map(|(k, _)| k.clone())
                {
                    keys.push(victim);
                }
            }
            let mut removed = Vec::with_capacity(keys.len());
            let mut dirs = BTreeSet::new();
            for key in keys {
                if let Some(listener) = state.listeners.remove(&key) {
                    if let Some(dir_name) = key.3.filter(|d| Some(d.as_str()) != launcher_dir) {
                        dirs.insert(dir_name);
                    }
                    listener.stop.store(true, Ordering::Release);
                    removed.push(listener);
                }
            }
            (removed, dirs)
        };
        if !evicted.is_empty() {
            stop_and_join_listeners(evicted);
        }
        if !touched_dirs.is_empty() {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let state = &mut *guard;
            let used: BTreeSet<&str> = state
                .listeners
                .keys()
                .filter_map(|k| k.3.as_deref())
                .collect();
            super::app_bindings_ext::prune_launcher_dirs(
                &used,
                &mut state.launcher_dirs,
                &touched_dirs,
                launcher_dir,
            );
        }
    }

    pub(super) fn app_bind_route(
        &self,
        req: &UdsRequest,
        host: &Host,
        calling_grant: Option<&AppGrant>,
    ) -> UdsResponse {
        super::app_bindings_ext::serve_app_bind(self, req, host, calling_grant)
    }

    pub(super) fn bind_route(
        &self,
        req: &UdsRequest,
        ctx: &AccessContext,
        host: &Host,
    ) -> UdsResponse {
        let result =
            (|| {
                if !ctx.is_owner {
                    return Err(reply::HostError::new(403, "the owner binds the app socket"));
                }
                let bind: AppBindRequest = serde_json::from_slice(&req.body).map_err(|error| {
                    reply::HostError::new(400, format!("invalid app binding: {error}"))
                })?;
                let grant = host.app_grants.get(&bind.app).ok_or_else(|| {
                    reply::HostError::new(403, "install and register the app first")
                })?;
                let base = grant.data_dir.as_deref().ok_or_else(|| {
                    reply::HostError::new(403, "the app grant has no data directory")
                })?;
                let (database, data) = match bind.database.as_deref() {
                    Some(db) => {
                        let database = app_api::target(Some(db), host)?.id;
                        let data = app_data::bound_dir(base, &host.home, &database)?;
                        (Some(Arc::from(database)), data)
                    }
                    None => (None, base.to_owned()),
                };
                self.reap_stale_before_bind(&host.app_grants, &bind.app, base, None, None);
                let binding = Arc::new(AppBinding::new(bind.app, database, base.to_owned(), data));
                self.start_in(binding, None, None)
            })();
        match result {
            Ok((socket, data_dir)) => reply::json_ok(&AppBindReply { socket, data_dir }),
            Err(error) => app_api::fail(&error),
        }
    }

    pub(super) fn start_in(
        &self,
        binding: Arc<AppBinding>,
        caller: Option<&str>,
        launcher_dir: Option<&str>,
    ) -> Result<(String, String), reply::HostError> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if self.stop.load(Ordering::Acquire) {
            return Err(reply::HostError::new(503, "the app socket is stopping"));
        }
        let key = (
            binding.app.clone(),
            binding.database.clone(),
            binding.base_data.clone(),
            launcher_dir.map(str::to_owned),
        );
        if let Some(listener) = state.listeners.get(&key) {
            return paths(&listener.socket, &listener.data);
        }
        if state.listeners.len() >= MAX_BINDINGS {
            return Err(reply::HostError::new(
                503,
                "the node has reached its app socket limit",
            ));
        }
        let id = state.next_id;
        state.next_id += 1;
        let path = state.socket_path(id, launcher_dir)?;
        let data = binding.data.clone();
        let socket = UdsSocket::bind_at(path.clone()).map_err(|error| {
            reply::HostError::internal(format!("could not bind app socket: {error}"))
        })?;
        let server = self.server.clone().bound_to(Arc::clone(&binding));
        let listener_stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&listener_stop);
        let thread = thread::Builder::new()
            .name("lastdbd-bound-app".into())
            .spawn(move || {
                if let Err(error) = server.serve(&socket, &thread_stop) {
                    tracing::error!(%error, "bound app socket stopped");
                }
            })
            .map_err(|error| {
                reply::HostError::internal(format!("could not start app socket: {error}"))
            })?;
        let answer = paths(&path, &data);
        state.listeners.insert(
            key,
            Listener {
                id,
                socket: path,
                data,
                caller: caller.map(str::to_owned),
                binding,
                stop: listener_stop,
                thread,
            },
        );
        answer
    }

    pub(super) fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        let (listeners, directory, launcher_dirs) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let listeners: Vec<Listener> =
                std::mem::take(&mut state.listeners).into_values().collect();
            for listener in &listeners {
                listener.stop.store(true, Ordering::Release);
            }
            (
                listeners,
                state.directory.take(),
                std::mem::take(&mut state.launcher_dirs),
            )
        };
        stop_and_join_listeners(listeners);
        if let Some(directory) = directory {
            let _ = std::fs::remove_dir(directory);
        }
        for directory in launcher_dirs {
            let _ = std::fs::remove_dir(directory);
        }
    }
}

impl Drop for AppBindings {
    fn drop(&mut self) {
        self.stop();
    }
}

impl State {
    fn socket_path(
        &mut self,
        id: u64,
        launcher_dir: Option<&str>,
    ) -> Result<PathBuf, reply::HostError> {
        if let Some(name) = launcher_dir {
            let directory = super::app_bindings_ext::ensure_launcher_dir(name)?;
            self.launcher_dirs.insert(directory.clone());
            return Ok(directory.join(id.to_string()));
        }
        if self.directory.is_none() {
            // This socket directory is private and short enough for macOS's sockaddr_un.
            let directory =
                Path::new("/tmp").join(format!("lastdb-app-{}", uuid::Uuid::new_v4().simple()));
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(&directory)
                .map_err(|error| {
                    reply::HostError::internal(format!(
                        "could not create app socket directory: {error}"
                    ))
                })?;
            self.directory = Some(directory);
        }
        Ok(self
            .directory
            .as_deref()
            .expect("app socket directory was created")
            .join(id.to_string()))
    }
}

fn paths(socket: &Path, data: &Path) -> Result<(String, String), reply::HostError> {
    match (socket.to_str(), data.to_str()) {
        (Some(socket), Some(data)) => Ok((socket.to_owned(), data.to_owned())),
        _ => Err(reply::HostError::internal(
            "app socket or data path is not UTF-8",
        )),
    }
}

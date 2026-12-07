//! Lazily bind app sockets to a database on the existing app worker pool.

use std::collections::BTreeMap;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::thread::{self, JoinHandle};

use fold_db::access::AccessContext;
use lastdb_api::{AppBindReply, AppBindRequest};

use super::{app_api, app_data, reply, UdsServer};
use crate::host::app_grants::AppGrant;
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::lastdb_uds::UdsSocket;

const MAX_BINDINGS: usize = 256;

static ACTIVE_STATES: Mutex<Vec<Weak<Mutex<State>>>> = Mutex::new(Vec::new());

pub(super) struct AppBinding {
    app: String,
    pub(super) database: Option<Arc<str>>,
    base_data: PathBuf,
    data: PathBuf,
}

impl AppBinding {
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
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    home: Option<PathBuf>,
    directory: Option<PathBuf>,
    next_id: u64,
    listeners: BTreeMap<(String, Option<Arc<str>>, PathBuf), Listener>,
}

struct Listener {
    socket: PathBuf,
    data: PathBuf,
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

pub(super) fn evict_app(home: &Path, app: &str) {
    let states: Vec<Arc<Mutex<State>>> = {
        let mut registry = ACTIVE_STATES.lock().unwrap_or_else(PoisonError::into_inner);
        let mut live = Vec::with_capacity(registry.len());
        registry.retain(|weak| {
            if let Some(strong) = weak.upgrade() {
                live.push(strong);
                true
            } else {
                false
            }
        });
        live
    };
    for state_mutex in states {
        let evicted = {
            let mut state = state_mutex.lock().unwrap_or_else(PoisonError::into_inner);
            if state.home.as_deref() != Some(home) {
                continue;
            }
            let keys: Vec<_> = state
                .listeners
                .keys()
                .filter(|(bound_app, _, _)| bound_app == app)
                .cloned()
                .collect();
            let mut removed = Vec::with_capacity(keys.len());
            for key in keys {
                if let Some(listener) = state.listeners.remove(&key) {
                    listener.stop.store(true, Ordering::Release);
                    removed.push(listener);
                }
            }
            removed
        };
        stop_and_join_listeners(evicted);
    }
}

impl AppBindings {
    pub(super) fn new(server: UdsServer, stop: Arc<AtomicBool>) -> Self {
        let state = Arc::new(Mutex::new(State::default()));
        {
            let mut registry = ACTIVE_STATES.lock().unwrap_or_else(PoisonError::into_inner);
            registry.retain(|weak| weak.strong_count() > 0);
            registry.push(Arc::downgrade(&state));
        }
        Self {
            server,
            stop,
            state,
        }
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
                let binding = Arc::new(AppBinding {
                    app: bind.app,
                    database,
                    base_data: base.to_owned(),
                    data,
                });
                self.start(&host.home, binding)
            })();
        match result {
            Ok((socket, data_dir)) => reply::json_ok(&AppBindReply { socket, data_dir }),
            Err(error) => app_api::fail(&error),
        }
    }

    fn start(
        &self,
        home: &Path,
        binding: Arc<AppBinding>,
    ) -> Result<(String, String), reply::HostError> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if self.stop.load(Ordering::Acquire) {
            return Err(reply::HostError::new(503, "the app socket is stopping"));
        }
        if state.home.is_none() {
            state.home = Some(home.to_path_buf());
        }
        let key = (
            binding.app.clone(),
            binding.database.clone(),
            binding.base_data.clone(),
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
        let path = state.socket_path(id)?;
        let data = binding.data.clone();
        let socket = UdsSocket::bind_at(path.clone()).map_err(|error| {
            reply::HostError::internal(format!("could not bind app socket: {error}"))
        })?;
        let server = self.server.clone().bound_to(binding);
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
                socket: path,
                data,
                stop: listener_stop,
                thread,
            },
        );
        answer
    }

    pub(super) fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        let (listeners, directory) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let listeners: Vec<Listener> =
                std::mem::take(&mut state.listeners).into_values().collect();
            for listener in &listeners {
                listener.stop.store(true, Ordering::Release);
            }
            (listeners, state.directory.take())
        };
        stop_and_join_listeners(listeners);
        if let Some(directory) = directory {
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
    fn socket_path(&mut self, id: u64) -> Result<PathBuf, reply::HostError> {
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

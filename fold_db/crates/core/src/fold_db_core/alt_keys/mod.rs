//! Alternate keys declared from fields and kept in a local sidecar.
//!
//! An app declares a schema's keys on each device (`PUT /v1/x/alternate-keys`).
//! The schema, the records, the cloud log and snapshots carry none of it: the
//! sidecar is `data/local/alt-keys/`, derived from the store and rebuilt by
//! LastDB. One follower task per store keeps it current from the store's
//! change list; a record commit only wakes it. Reads through a declared key
//! wait for the follower to reach the change list head, then check each entry
//! against its record.
//!
//! A named alternate key is read only from this sidecar. A schema may still
//! name alternate addresses that a mutation supplies. Those values travel on
//! the record and are not an index.

mod build;
mod follower;
pub(crate) mod rows;

pub(crate) use follower::spawn;

use crate::alternate_keys::AlternateEntry;
use crate::db_operations::DbOperations;
use crate::schema::types::{Schema, SchemaError};
use crate::storage::disk_pack::local_alt_keys::SidecarHome;
use rows::{Hw, KeyDef, KeyState};
use schema_types::alternate_key_recipe::{AlternateKeyRecipe, AlternateKeySet};
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Mutex, Notify};

/// The longest a read waits for the sidecar to reach the change list head.
const CATCH_UP: Duration = Duration::from_secs(2);
/// Definition rows one load page reads.
const DEFS_PAGE: usize = 1024;
/// The most often the follower logs a step it runs again.
const WARN_EVERY: Duration = Duration::from_secs(60);

pub(crate) const BUILDING: &str = "alternate key building";
pub(crate) const CATCHING_UP: &str = "alternate key catching up";
/// A page found no entry that still matches and could not move its cursor.
pub(crate) const PAGE_FILTERED: &str = "alternate key page filtered; retry";
const UNAVAILABLE: &str = "the alternate-key sidecar of this store is unavailable";

type Defs = BTreeMap<String, BTreeMap<String, KeyDef>>;

/// One declared key as the status call reports it.
#[derive(Clone, Debug, Serialize)]
pub struct AlternateKeyStatus {
    pub name: String,
    pub definition: AlternateKeyRecipe,
    /// `building` or `ready`.
    pub state: &'static str,
    /// Records with an entry.
    pub entries: u64,
    /// Records left out because a part has no value.
    pub missing: u64,
}

/// The sidecar of one store, its loaded definitions, and its high-water mark.
pub struct AltKeys {
    home: Option<Arc<SidecarHome>>,
    defs: RwLock<Defs>,
    hw: watch::Sender<Hw>,
    wake: Arc<Notify>,
    /// Set after a follower error: the next step rebuilds every key.
    stale: AtomicBool,
    stopped: AtomicBool,
    /// Held by every sidecar write: the follower's steps and a declaration.
    lock: Mutex<()>,
}

impl AltKeys {
    /// Open the sidecar of the store `db` serves. A sidecar that cannot open
    /// is logged, and declared keys are then unavailable.
    pub(crate) async fn open(db: &DbOperations) -> Arc<Self> {
        let runtime = db.native_runtime();
        let wake = Arc::clone(&runtime.alt_keys_wake);
        let opened = SidecarHome::open(&runtime, db.records().format.content_key());
        let home = match opened {
            Ok(home) => Some(Arc::new(home)),
            Err(error) => {
                tracing::error!(%error, "the alternate-key sidecar did not open; declared keys are unavailable");
                None
            }
        };
        let (defs, hw) = match &home {
            Some(home) => load(home).await.unwrap_or_else(|error| {
                tracing::warn!(%error, "the alternate-key sidecar rows are unreadable; declared keys are gone until an app declares them again");
                (Defs::new(), Hw::default())
            }),
            None => (Defs::new(), Hw::default()),
        };
        Arc::new(Self {
            home,
            defs: RwLock::new(defs),
            hw: watch::Sender::new(hw),
            wake,
            stale: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
            lock: Mutex::new(()),
        })
    }

    fn defs(&self) -> RwLockReadGuard<'_, Defs> {
        self.defs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set_defs(&self, defs: Defs) {
        *self
            .defs
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = defs;
    }

    fn home(&self) -> Result<&Arc<SidecarHome>, SchemaError> {
        self.home
            .as_ref()
            .ok_or_else(|| SchemaError::Blocked(UNAVAILABLE.into()))
    }

    /// The recipe of a ready key, `None` when the sidecar does not declare it,
    /// and the refusal `alternate key building` while it builds.
    pub(crate) fn declared(
        &self,
        schema: &str,
        name: &str,
    ) -> Result<Option<AlternateKeyRecipe>, SchemaError> {
        match self.defs().get(schema).and_then(|keys| keys.get(name)) {
            Some(def) if def.state == KeyState::Ready => Ok(Some(def.recipe.clone())),
            Some(def) if def.state != KeyState::Removing => {
                Err(SchemaError::Blocked(BUILDING.into()))
            }
            _ => Ok(None),
        }
    }

    /// Wait until the sidecar holds every change up to `head` of the change
    /// list `id`, for at most two seconds.
    pub(crate) async fn wait_caught_up(&self, id: &str, head: u64) -> Result<(), SchemaError> {
        let reached = |hw: &Hw| hw.id == id && hw.seq >= head;
        let mut seen = self.hw.subscribe();
        {
            let now = seen.borrow_and_update();
            if now.id == id && now.seq >= head {
                return Ok(());
            }
        }
        self.wake.notify_one();
        let waited = tokio::time::timeout(CATCH_UP, seen.wait_for(reached)).await;
        if matches!(waited, Ok(Ok(_))) {
            return Ok(());
        }
        Err(SchemaError::Blocked(CATCHING_UP.into()))
    }

    /// Up to `limit` entries with `start <= row key < end`.
    pub(crate) async fn entries(
        &self,
        start: Vec<u8>,
        end: Vec<u8>,
        limit: usize,
    ) -> Result<Vec<AlternateEntry>, SchemaError> {
        let home = self.home()?;
        let found = home.range(start, end, limit).await?;
        found
            .iter()
            .map(|(_, value)| rows::decode(value))
            .collect::<Result<_, _>>()
            .inspect_err(|_| home.mark_damaged())
    }

    /// Replace the key set of `schema`. A new or changed key builds; a removed
    /// key's rows are deleted by the follower. Sending the same set again
    /// changes nothing.
    pub(crate) async fn declare(
        &self,
        schema: &Schema,
        set: &AlternateKeySet,
    ) -> Result<Vec<AlternateKeyStatus>, SchemaError> {
        set.validate(schema).map_err(SchemaError::InvalidData)?;
        let home = self.home()?;
        let _held = self.lock.lock().await;
        let mut defs = self.defs().clone();
        let current = defs.entry(schema.name.clone()).or_default();
        let mut ops = Vec::new();
        for (name, recipe) in &set.keys {
            let kept = current
                .get(name)
                .is_some_and(|def| def.recipe == *recipe && def.state != KeyState::Removing);
            if !kept {
                let def = KeyDef::building(recipe.clone());
                ops.push((rows::def_key(&schema.name, name), Some(rows::encode(&def)?)));
                current.insert(name.clone(), def);
            }
        }
        for (name, def) in current {
            if !set.keys.contains_key(name) && def.state != KeyState::Removing {
                def.state = KeyState::Removing;
                let row = rows::encode::<KeyDef>(def)?;
                ops.push((rows::def_key(&schema.name, name), Some(row)));
            }
        }
        defs.retain(|_, keys| !keys.is_empty());
        home.commit(ops).await?;
        self.set_defs(defs);
        self.wake.notify_one();
        Ok(self.status(&schema.name))
    }

    /// True when this device declares no key, so the sidecar follows nothing.
    pub(crate) fn declares_none(&self) -> bool {
        self.defs().is_empty()
    }

    /// True when a declared key is still built from the records.
    pub(crate) fn building(&self) -> bool {
        self.defs()
            .values()
            .flat_map(BTreeMap::values)
            .any(|def| matches!(def.state, KeyState::Building { .. }))
    }

    /// Every key the sidecar declares for `schema`, in name order.
    pub(crate) fn status(&self, schema: &str) -> Vec<AlternateKeyStatus> {
        self.defs()
            .get(schema)
            .into_iter()
            .flatten()
            .filter_map(|(name, def)| {
                let state = match def.state {
                    KeyState::Ready => "ready",
                    KeyState::Building { .. } => "building",
                    KeyState::Removing => return None,
                };
                Some(AlternateKeyStatus {
                    name: name.clone(),
                    definition: def.recipe.clone(),
                    state,
                    entries: def.entries,
                    missing: def.missing,
                })
            })
            .collect()
    }

    /// Stop the follower and seal the sidecar's commit log.
    pub(crate) async fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.wake.notify_one();
        let _held = self.lock.lock().await;
        if let Some(home) = &self.home {
            if let Err(error) = home.close() {
                tracing::warn!(%error, "the alternate-key sidecar did not close cleanly");
            }
        }
    }
}

/// Rate-limited logs of the steps the follower runs again.
#[derive(Default)]
struct Retries {
    logged: Option<Instant>,
    /// Steps that failed since the last log.
    unlogged: u64,
}

impl Retries {
    fn failed(&mut self, error: &SchemaError) {
        if self.logged.is_some_and(|at| at.elapsed() < WARN_EVERY) {
            self.unlogged += 1;
            return;
        }
        tracing::warn!(
            %error,
            earlier = self.unlogged,
            "an alternate-key follower step failed; the same step runs again"
        );
        (self.logged, self.unlogged) = (Some(Instant::now()), 0);
    }
}

/// Every definition row, page by page, and the high-water mark.
async fn load(home: &Arc<SidecarHome>) -> Result<(Defs, Hw), SchemaError> {
    let prefix = rows::DEF_PREFIX;
    let (mut start, end) = (prefix.as_bytes().to_vec(), rows::prefix_end(prefix));
    let mut defs = Defs::new();
    loop {
        let found = home.range(start, end.clone(), DEFS_PAGE).await?;
        let full = found.len() == DEFS_PAGE;
        let mut last = None;
        for (key, value) in found {
            if let Some((schema, name)) = rows::parse_def_key(&key) {
                defs.entry(schema)
                    .or_default()
                    .insert(name, rows::decode(&value)?);
            }
            last = Some(key);
        }
        match last.filter(|_| full) {
            Some(key) => {
                start = key.into_bytes();
                start.push(0);
            }
            None => break,
        }
    }
    let hw = home.get_many(vec![rows::HW_KEY.to_owned()]).await?;
    let hw = match hw.into_iter().next().flatten() {
        Some(bytes) => rows::decode(&bytes)?,
        None => Hw::default(),
    };
    Ok((defs, hw))
}

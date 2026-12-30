//! What each direct-R2 database of a home does next: its driver, its deadline and its last refusal.
//! Every database has its own slot, so one that cannot connect never changes another.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use app_identity_crypto::SigningKey;
use zeroize::Zeroizing;

use super::driver_types::FOREGROUND;
use super::{enroll, member_driver, DevDriver, DirectRead, DirectWriter};
use crate::host::{databases::KeySource, owned::ReadKey, Host};
use crate::log_sync::personal::direct_snapshot::renew::Renewal;

/// The longest wait before the slots are looked at again.
const IDLE: Duration = Duration::from_secs(10 * 60);

/// What every database of the home connects with.
pub(super) struct Connection {
    relay: String,
    signing_key: SigningKey,
    read: DirectRead,
    write: DirectWriter,
    personal: String,
}

impl Connection {
    /// Enroll or resume one open database.
    pub(super) async fn open(&self, host: &Host, id: &str) -> Result<DevDriver, String> {
        if is_shared_locator(host, id) {
            return member_driver::open(host, &self.relay, id, &self.personal, &self.signing_key)
                .await;
        }
        enroll::one(
            host,
            &self.relay,
            id,
            &self.personal,
            &self.signing_key,
            &self.read,
            &self.write,
        )
        .await
    }

    /// Publish a snapshot that a turn cut, while the turns go on.
    pub(super) async fn publish(&self, host: &Host, renewal: Renewal) {
        renewal
            .publish(host, &self.read, &self.write, &self.relay)
            .await;
    }
}

/// One database between its turns.
struct Slot {
    /// `None` until the database connects, and while its turn runs.
    driver: Option<DevDriver>,
    due: Instant,
    /// The delay its last refusal got. `None` after a clean turn.
    refused: Option<Duration>,
    running: bool,
    /// It has local work or a retry: the next turn looks for news at once.
    woken: bool,
    /// Its backoff was dropped while its turn still ran.
    reset: bool,
    /// An app that is watching asked for news. Unlike `woken`, it keeps [`FOREGROUND`] between
    /// turns, so an app that asks all the time does not run one turn after another.
    look: bool,
    /// When its last turn ended.
    ended: Option<Instant>,
}

impl Slot {
    /// When a look that an app asked for may start.
    fn look_at(&self) -> Instant {
        let now = Instant::now();
        self.ended.map_or(now, |at| now.max(at + FOREGROUND))
    }
}

/// A turn to run. [`DevSupervisor::end`] takes the driver back.
pub(super) struct Start {
    pub(super) id: String,
    pub(super) driver: Option<DevDriver>,
    pub(super) woken: bool,
}

/// The direct-R2 databases of a home. A database connects in its own first turn.
pub struct DevSupervisor {
    connection: Arc<Connection>,
    slots: BTreeMap<String, Slot>,
}

impl DevSupervisor {
    /// No network. Only a fault of the whole home is an error here.
    pub(super) fn new(host: &Host, relay: &str, origin: Option<&str>) -> Result<Self, String> {
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let signing_key = SigningKey::from_bytes(&seed);
        let read_origin = match origin {
            Some(origin) => origin.to_owned(),
            None => super::read_origin()?,
        };
        Ok(Self {
            connection: Arc::new(Connection {
                relay: relay.to_owned(),
                read: DirectRead::new(&read_origin)?,
                write: DirectWriter::new(relay, signing_key.clone())?,
                signing_key,
                personal: host.owned.default_id().to_owned(),
            }),
            slots: BTreeMap::new(),
        })
    }

    pub(super) fn relay(&self) -> &str {
        &self.connection.relay
    }

    pub(super) fn connection(&self) -> Arc<Connection> {
        Arc::clone(&self.connection)
    }

    /// Give each new database a slot, due now. Drop the slot of one that left the home.
    pub(super) fn refresh(&mut self, host: &Host) {
        let wanted = sync_ids(host);
        for id in &wanted {
            self.slots.entry(id.clone()).or_insert_with(|| Slot {
                driver: None,
                due: Instant::now(),
                refused: None,
                running: false,
                woken: false,
                reset: false,
                look: false,
                ended: None,
            });
        }
        self.slots
            .retain(|id, slot| slot.running || wanted.contains(id));
    }

    /// Take the turn that has waited longest among those that are due, except `skip`.
    pub(super) fn start(&mut self, skip: &BTreeSet<String>) -> Option<Start> {
        let now = Instant::now();
        let id = self
            .slots
            .iter()
            .filter(|(id, slot)| !slot.running && slot.due <= now && !skip.contains(*id))
            .min_by_key(|(_, slot)| slot.due)
            .map(|(id, _)| id.clone())?;
        let slot = self.slots.get_mut(&id)?;
        slot.running = true;
        Some(Start {
            driver: slot.driver.take(),
            woken: std::mem::take(&mut slot.woken) | std::mem::take(&mut slot.look),
            id,
        })
    }

    /// Time until the next turn can start.
    pub(super) fn pause(&self) -> Duration {
        self.slots
            .values()
            .filter(|slot| !slot.running)
            .map(|slot| slot.due.saturating_duration_since(Instant::now()))
            .min()
            .unwrap_or(IDLE)
            .min(IDLE)
    }

    /// Put a turn back. A wake that came while it ran makes the next one due at once, except
    /// that local work never ends a backoff.
    pub(super) fn end(
        &mut self,
        id: &str,
        driver: Option<DevDriver>,
        wait: Duration,
        refused: bool,
    ) {
        let Some(slot) = self.slots.get_mut(id) else {
            return;
        };
        slot.running = false;
        slot.driver = driver;
        slot.refused = refused.then_some(wait);
        let again = std::mem::take(&mut slot.reset) || (slot.woken && !refused);
        let now = Instant::now();
        slot.ended = Some(now);
        slot.due = now + if again { Duration::ZERO } else { wait };
        if slot.look && !refused {
            slot.due = slot.due.min(slot.look_at());
        }
    }

    /// An app that is watching wants news. A refused database keeps its backoff.
    pub(super) fn look(&mut self, id: &str) {
        if let Some(slot) = self.slots.get_mut(id) {
            slot.look = true;
            if slot.refused.is_none() {
                slot.due = slot.due.min(slot.look_at());
            }
        }
    }

    /// Local work. A refused database keeps its backoff.
    pub(super) fn wake(&mut self, id: &str) {
        if let Some(slot) = self.slots.get_mut(id) {
            slot.woken = true;
            if slot.refused.is_none() {
                slot.due = Instant::now();
            }
        }
    }

    /// An explicit retry of one database: drop its backoff.
    pub(super) fn reset(&mut self, id: &str) {
        if let Some(slot) = self.slots.get_mut(id) {
            slot.woken = true;
            slot.reset = slot.running;
            slot.refused = None;
            slot.due = Instant::now();
        }
    }

    pub(super) fn reset_all(&mut self) {
        for id in self.ids() {
            self.reset(&id);
        }
    }

    /// Bring every refused database forward to a sooner account recheck.
    pub(super) fn recheck_within(&mut self, wait: Duration) {
        let limit = Instant::now() + wait;
        for slot in self.slots.values_mut().filter(|s| s.refused.is_some()) {
            slot.due = slot.due.min(limit);
        }
    }

    /// The delay of the last refusal, for the next backoff step.
    pub(super) fn prior(&self, id: &str) -> Option<Duration> {
        self.slots.get(id)?.refused
    }

    /// Whether an open database is refused. One that still waits to open reports its own cause.
    pub(super) fn any_refused(&self, host: &Host) -> bool {
        self.slots
            .iter()
            .any(|(id, slot)| slot.refused.is_some() && host.databases.get(id).is_some())
    }

    pub(super) fn ids(&self) -> Vec<String> {
        self.slots.keys().cloned().collect()
    }
}

/// The databases this node owns that are open and sync from their own keys.
pub(super) fn owned_ids(host: &Host) -> Vec<String> {
    let rows = host.owned.rows();
    rows.iter()
        .filter(|row| {
            matches!(row.read_key, ReadKey::Derived)
                && serving(host, &row.id)
                    .is_some_and(|database| matches!(database.keys, KeySource::SeedAndId))
        })
        .map(|row| row.id.clone())
        .collect()
}

fn sync_ids(host: &Host) -> BTreeSet<String> {
    let mut wanted: BTreeSet<String> = owned_ids(host).into_iter().collect();
    let rows = host.owned.rows();
    let received = rows.iter().filter(|row| {
        matches!(row.read_key, ReadKey::Given { .. })
            && (host.databases.waiting_entry(&row.id).is_some()
                || serving(host, &row.id).is_some_and(|database| database.is_shared()))
    });
    wanted.extend(received.map(|row| row.id.clone()));
    wanted
}

fn serving(host: &Host, id: &str) -> Option<Arc<crate::host::databases::Database>> {
    let database = host.databases.find(id)?.ok()?;
    host.databases.is_serving(&database).then_some(database)
}

fn is_shared_locator(host: &Host, id: &str) -> bool {
    matches!(
        host.owned.row_of(id).as_ref().map(|row| &row.read_key),
        Some(ReadKey::Given { .. })
    )
}

//! Direct-R2 supervisor over owned SeedAndId databases and accepted shares.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use app_identity_crypto::SigningKey;
use zeroize::Zeroizing;

use super::{enroll, member_enroll, DevDriver, DevStep, DirectRead, DirectWriter};
use crate::host::{databases::KeySource, owned::ReadKey, Host};

/// One live coordinator for all owned direct-R2 databases of a home.
pub struct DevSupervisor {
    relay: String,
    signing_key: SigningKey,
    read: DirectRead,
    write: DirectWriter,
    personal: String,
    drivers: BTreeMap<String, DevDriver>,
    /// When a refused database is due again, and the delay it got.
    holds: BTreeMap<String, (Instant, Duration)>,
}

impl DevSupervisor {
    /// Enroll every currently open owned database, personal first.
    pub(super) async fn prepare(host: &Host, relay: &str) -> Result<Self, String> {
        Self::prepare_from(host, relay, None).await
    }

    pub(super) async fn prepare_from(
        host: &Host,
        relay: &str,
        origin: Option<&str>,
    ) -> Result<Self, String> {
        let personal = host.owned.default_id().to_owned();
        let seed = Zeroizing::new(host.keypair.secret_key_bytes());
        let signing_key = SigningKey::from_bytes(&seed);
        let read_origin = match origin {
            Some(origin) => origin.to_owned(),
            None => super::dev_read_origin()?,
        };
        let read = DirectRead::new(&read_origin)?;
        let write = DirectWriter::new(relay, signing_key.clone())?;
        let mut supervisor = Self {
            relay: relay.to_owned(),
            signing_key,
            read,
            write,
            personal,
            drivers: BTreeMap::new(),
            holds: BTreeMap::new(),
        };
        if let Some((_, error)) = supervisor.sync_owned(host).await.into_iter().next() {
            return Err(error);
        }
        if supervisor.drivers.is_empty() {
            return Err("direct R2 requires at least one owned database".into());
        }
        if !supervisor.drivers.contains_key(&supervisor.personal) {
            return Err("direct R2 requires the private default database".into());
        }
        Ok(supervisor)
    }

    pub(super) fn relay(&self) -> &str {
        &self.relay
    }

    /// Open drivers for newly created owned databases; drop ones that left the table.
    /// Returns each database that could not enroll and why. The others still open.
    pub(super) async fn sync_owned(&mut self, host: &Host) -> Vec<(String, String)> {
        let mut failed = Vec::new();
        let mut wanted = sync_ids(host);
        if let Some(index) = wanted.iter().position(|id| id == &self.personal) {
            wanted.swap(0, index);
        }
        for id in &wanted {
            if self.drivers.contains_key(id) || self.is_held(id) {
                continue;
            }
            match self.open(host, id).await {
                Ok(driver) => {
                    self.release(id);
                    self.drivers.insert(id.clone(), driver);
                }
                Err(error) => failed.push((id.clone(), error)),
            }
        }
        self.drivers
            .retain(|id, _| wanted.iter().any(|keep| keep == id));
        self.holds.retain(|id, _| host.owned.row_of(id).is_some());
        failed
    }

    async fn open(&self, host: &Host, id: &str) -> Result<DevDriver, String> {
        if is_shared_locator(host, id) {
            return member_enroll::driver(host, &self.relay, id, &self.personal, &self.signing_key)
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

    /// Leave one refused database alone for `wait`. The others keep their turns.
    pub(super) fn hold(&mut self, id: &str, wait: Duration) {
        self.holds
            .insert(id.to_owned(), (Instant::now() + wait, wait));
    }

    pub(super) fn is_held(&self, id: &str) -> bool {
        self.holds
            .get(id)
            .is_some_and(|(due, _)| *due > Instant::now())
    }

    /// The delay of the last refusal, for the next backoff step.
    pub(super) fn prior(&self, id: &str) -> Option<Duration> {
        self.holds.get(id).map(|(_, wait)| *wait)
    }

    pub(super) fn release(&mut self, id: &str) {
        self.holds.remove(id);
    }

    pub(super) fn release_all(&mut self) {
        self.holds.clear();
    }

    /// Bring every refused database forward to a sooner account recheck.
    pub(super) fn recheck_within(&mut self, wait: Duration) {
        let limit = Instant::now() + wait;
        for (due, _) in self.holds.values_mut() {
            *due = (*due).min(limit);
        }
    }

    /// Time until the first refused database is due, or `None` when none is refused.
    pub(super) fn next_retry(&self) -> Option<Duration> {
        let now = Instant::now();
        self.holds
            .values()
            .map(|(due, _)| due.saturating_duration_since(now))
            .min()
    }

    pub(super) fn get_mut(&mut self, id: &str) -> Option<&mut DevDriver> {
        self.drivers.get_mut(id)
    }

    pub(super) fn ids(&self) -> Vec<String> {
        self.drivers.keys().cloned().collect()
    }

    pub(super) async fn step_one(
        &mut self,
        host: &Host,
        id: &str,
        wake: bool,
    ) -> Result<DevStep, String> {
        let driver = self
            .drivers
            .get_mut(id)
            .ok_or("direct R2 database is not enrolled")?;
        driver.step(host, wake).await
    }
}

fn sync_ids(host: &Host) -> Vec<String> {
    let mut wanted = Vec::new();
    for row in host.owned.rows() {
        let Some(Ok(database)) = host.databases.find(&row.id) else {
            continue;
        };
        if !host.databases.is_serving(&database) {
            continue;
        }
        match &row.read_key {
            ReadKey::Derived
                if !database.is_shared() && matches!(database.keys, KeySource::SeedAndId) =>
            {
                wanted.push(row.id.clone());
            }
            ReadKey::Given { link, .. }
                if database.is_shared()
                    && crate::share_link::open(link)
                        .ok()
                        .is_some_and(|opened| opened.is_direct_r2()) =>
            {
                wanted.push(row.id.clone());
            }
            _ => {}
        }
    }
    wanted.sort();
    wanted
}

fn is_shared_locator(host: &Host, id: &str) -> bool {
    matches!(
        host.owned.row_of(id).as_ref().map(|row| &row.read_key),
        Some(ReadKey::Given { .. })
    )
}

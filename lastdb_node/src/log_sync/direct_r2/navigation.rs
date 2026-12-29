//! Independent refresh of immutable-navigation metadata; bundle misses do not poll this cache.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use app_identity_crypto::{hex_lower, VerifyingKey};
use cloud_log_storage::{
    seal_object, sign_metadata, LatestSnapshot, RegisteredStream, StreamRegistry, WriteCondition,
    WriteTarget,
};
use relay_protocol::MANIFEST_LIMIT;

use super::{lookup, paths, DirectRead, Fetch};

mod floor;

/// Authenticated navigation metadata; the writer only uses `roster_etag` for a CAS.
pub struct Navigation {
    pub roster: StreamRegistry,
    pub latest: Option<LatestSnapshot>,
    pub roster_etag: Option<String>,
}

/// Runtime view for an explicitly selected creation and generation.
pub struct NavigationCache {
    owner: String,
    database: String,
    creation: String,
    generation: String,
    prefix: Option<String>,
    prefix_epoch: u64,
    interval: Duration,
    fetched: Option<Instant>,
    held: Option<Navigation>,
    directory: Option<bool>,
    floor_path: Option<PathBuf>,
}

impl NavigationCache {
    /// Build an empty cache. A caller should seed any durable rollback floor through `verify_floor`
    /// before serving its first turn; a new owner uses the authenticated baseline.
    #[must_use]
    pub fn new(
        owner: String,
        database: String,
        creation: String,
        generation: String,
        interval: Duration,
    ) -> Self {
        Self {
            owner,
            database,
            creation,
            generation,
            prefix: None,
            prefix_epoch: 0,
            interval,
            fetched: None,
            held: None,
            directory: None,
            floor_path: None,
        }
    }

    #[must_use]
    pub(in crate::log_sync) fn with_prefix(
        mut self,
        prefix: Option<String>,
        prefix_epoch: u64,
    ) -> Self {
        self.prefix = prefix;
        self.prefix_epoch = prefix_epoch;
        self
    }

    /// Move this cache to a newer snapshot prefix returned by DynamoDB (`frame_relay`).
    pub(in crate::log_sync) fn switch_prefix(&mut self, prefix: String, prefix_epoch: u64) {
        self.generation.clone_from(&prefix);
        self.prefix = Some(prefix);
        self.prefix_epoch = prefix_epoch;
        self.fetched = None;
        self.held = None;
    }

    pub(in crate::log_sync) fn with_floor(mut self, cursor: &std::path::Path) -> Self {
        let mut path = cursor.as_os_str().to_owned();
        path.push(".navigation");
        self.floor_path = Some(path.into());
        self
    }

    /// The freshest verified roster and pointer, never partially replaced.
    #[must_use]
    pub fn current(&self) -> Option<&Navigation> {
        self.held.as_ref()
    }

    pub(in crate::log_sync) fn uses_directory(&self) -> bool {
        self.directory == Some(true)
    }

    /// Whether the snapshot of this prefix may still be on its way.
    pub(super) fn may_open(&self) -> bool {
        self.prefix.is_some()
    }

    pub(super) fn remaining(&self) -> Duration {
        self.fetched.map_or(Duration::ZERO, |last| {
            self.interval.saturating_sub(last.elapsed())
        })
    }

    /// Fetch metadata only on its own deadline, explicit wake, or known recovery gap.
    ///
    /// # Errors
    /// Refuses missing roster, wrong owner/creation/generation, or rollback/fork.
    pub async fn refresh(
        &mut self,
        read: &DirectRead,
        key: &[u8; 32],
        owner: &VerifyingKey,
        immediate: bool,
    ) -> Result<(), String> {
        let now = Instant::now();
        if !immediate
            && self
                .fetched
                .is_some_and(|last| now.duration_since(last) < self.interval)
        {
            return Ok(());
        }
        let roster_path = paths::streams_key(&self.owner, &self.database, self.prefix.as_deref())?;
        let latest_path = paths::latest_key(&self.owner, &self.database, self.prefix.as_deref())?;
        let (registry, pointer) = tokio::try_join!(
            read.get(&roster_path, MANIFEST_LIMIT as usize),
            read.get(&latest_path, MANIFEST_LIMIT as usize),
        )?;
        let Fetch::Found(registry) = registry else {
            return Err("direct R2 has no authenticated stream roster".into());
        };
        let pointer = match &pointer {
            Fetch::Found(raw) => Some(raw.bytes.as_slice()),
            Fetch::Missing => None,
        };
        let directory = lookup::is_directory(&registry.bytes);
        if self.directory.is_some_and(|prior| prior != directory)
            || pointer.is_some_and(|bytes| lookup::is_directory(bytes) != directory)
            // A prefix opens before its snapshot is there.
            || (directory && pointer.is_none() && self.prefix.is_none())
        {
            return Err("inconsistent direct R2 navigation format or missing snapshot".into());
        }
        let roster = lookup::roster(&registry.bytes, &roster_path, key, owner)?;
        let latest = pointer
            .map(|bytes| lookup::latest(bytes, &latest_path, key, owner))
            .transpose()?;
        let signer = hex_lower(&owner.to_bytes());
        if roster.creation_id != self.creation
            || roster.generation != self.generation
            || !roster.streams.iter().any(|s| s.signer == signer)
            || latest
                .as_ref()
                .is_some_and(|s| s.creation_id != self.creation || s.generation != self.generation)
        {
            return Err("direct R2 navigation disagrees with the verified database scope".into());
        }
        let next = Navigation {
            roster,
            latest,
            roster_etag: registry.etag,
        };
        if let Some(prior) = &self.held {
            verify_floor(prior, &next)?;
        }
        if let Some(path) = &self.floor_path {
            let sealed = floor::Sealed::new(
                &registry.bytes,
                pointer,
                self.prefix.clone(),
                self.prefix_epoch,
            );
            sealed.advance(path, &next, self, key, owner)?;
        }
        self.directory = Some(directory);
        self.held = Some(next);
        self.fetched = Some(now);
        Ok(())
    }

    /// Prepare an exact signed/encrypted CAS for one new writer. The caller persists the bytes
    /// and upload ID before invoking the writer, and refreshes/reconciles on a failed CAS.
    ///
    /// # Errors
    /// Refuses an unknown registry, conflicting stream binding, bad owner, or unverifiable ETag.
    pub fn prepare_registration(
        &self,
        writer: RegisteredStream,
        signer: &app_identity_crypto::SigningKey,
        key: &[u8; 32],
    ) -> Result<Option<RosterUpdate>, String> {
        if self.uses_directory() {
            return Err("only the service may update the direct R2 writer directory".into());
        }
        let held = self
            .held
            .as_ref()
            .ok_or("direct R2 registration needs a verified registry")?;
        if writer.signer != hex_lower(&signer.verifying_key().to_bytes()) {
            return Err("direct R2 registration must name the owner signer".into());
        }
        if let Some(existing) = held
            .roster
            .streams
            .iter()
            .find(|row| row.stream == writer.stream)
        {
            return if *existing == writer {
                Ok(None)
            } else {
                Err("direct R2 stream binding conflicts".into())
            };
        }
        let etag = held
            .roster_etag
            .clone()
            .ok_or("direct R2 registry returned no ETag")?;
        let mut revised = held.roster.clone();
        revised.revision = revised
            .revision
            .checked_add(1)
            .ok_or("direct R2 registry revision overflow")?;
        revised.streams.push(writer);
        revised.validate()?;
        let target = WriteTarget::Streams {
            database_id: self.database.clone(),
        };
        let condition = WriteCondition::MatchEtag { etag };
        condition.validate(&target)?;
        let path = target.key_at(&self.owner, self.prefix.as_deref())?;
        let signed =
            sign_metadata(&path, signer, &revised).map_err(|_| "cannot sign direct R2 registry")?;
        let bytes = seal_object(&path, key, &signed, rand::random())
            .map_err(|_| "cannot seal direct R2 registry")?;
        if bytes.len() as u64 > MANIFEST_LIMIT {
            return Err("direct R2 registry exceeds its byte limit".into());
        }
        Ok(Some(RosterUpdate {
            target,
            condition,
            bytes,
        }))
    }
}

/// A registry update, not yet authorized for PUT.
pub struct RosterUpdate {
    pub target: WriteTarget,
    pub condition: WriteCondition,
    pub bytes: Vec<u8>,
}

/// Refuse rollback and stream removal in the no-retirement DEV scope.
///
/// # Errors
/// Refuses lower/same-but-different revisions, lost streams, or rollback of the pointer.
pub fn verify_floor(prior: &Navigation, next: &Navigation) -> Result<(), String> {
    if prior.roster.creation_id != next.roster.creation_id
        || prior.roster.generation != next.roster.generation
        || next.roster.revision < prior.roster.revision
        || (next.roster.revision == prior.roster.revision && next.roster != prior.roster)
        || prior
            .roster
            .streams
            .iter()
            .any(|old| !next.roster.streams.contains(old))
    {
        return Err("direct R2 stream registry regressed, forked or removed a writer".into());
    }
    if let Some(old) = &prior.latest {
        let new = next
            .latest
            .as_ref()
            .ok_or("direct R2 latest pointer disappeared")?;
        if old.creation_id != new.creation_id
            || old.generation != new.generation
            || new.revision < old.revision
            || (new.revision == old.revision && new != old)
        {
            return Err("direct R2 latest pointer regressed or forked".into());
        }
    }
    Ok(())
}

//! Independent refresh of immutable-navigation metadata; bundle misses do not poll this cache.

use std::time::{Duration, Instant};

use app_identity_crypto::{hex_lower, VerifyingKey};
use relay_protocol::r2_sync::{
    open_object, seal_object, sign_metadata, verify_metadata, LatestSnapshot, ObjectKey,
    RegisteredStream, StreamRegistry, WriteCondition, WriteTarget,
};
use relay_protocol::MANIFEST_LIMIT;
use serde::de::DeserializeOwned;

use super::DirectRead;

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
    interval: Duration,
    fetched: Option<Instant>,
    held: Option<Navigation>,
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
            interval,
            fetched: None,
            held: None,
        }
    }

    /// The freshest verified roster and pointer, never partially replaced.
    #[must_use]
    pub fn current(&self) -> Option<&Navigation> {
        self.held.as_ref()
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
        let roster_path = ObjectKey::streams(&self.owner, &self.database)?;
        let latest_path = ObjectKey::latest(&self.owner, &self.database)?;
        let (roster, latest) = tokio::try_join!(
            metadata::<StreamRegistry>(read, &roster_path, key, owner),
            metadata::<LatestSnapshot>(read, &latest_path, key, owner),
        )?;
        let (roster, roster_etag) = roster.ok_or("direct R2 has no authenticated stream roster")?;
        roster.validate()?;
        let latest = latest.map(|(value, _)| value);
        if let Some(value) = &latest {
            value.validate()?;
        }
        let signer = hex_lower(&owner.to_bytes());
        if roster.creation_id != self.creation
            || roster.generation != self.generation
            || roster.streams.iter().any(|s| s.signer != signer)
            || latest
                .as_ref()
                .is_some_and(|s| s.creation_id != self.creation || s.generation != self.generation)
        {
            return Err("direct R2 navigation disagrees with the verified database scope".into());
        }
        let next = Navigation {
            roster,
            latest,
            roster_etag,
        };
        if let Some(prior) = &self.held {
            verify_floor(prior, &next)?;
        }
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
        let path = target.key(&self.owner)?;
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

async fn metadata<T: DeserializeOwned>(
    read: &DirectRead,
    path: &ObjectKey,
    key: &[u8; 32],
    owner: &VerifyingKey,
) -> Result<Option<(T, Option<String>)>, String> {
    let super::Fetch::Found(raw) = read.get(path, MANIFEST_LIMIT as usize).await? else {
        return Ok(None);
    };
    let opened = open_object(path, key, &raw.bytes)
        .map_err(|_| "cannot open direct R2 navigation object")?;
    Ok(Some((verify_metadata(path, owner, &opened)?, raw.etag)))
}

//! Owner-only snapshot selection and native staging for direct R2 sync.

use std::collections::BTreeMap;

use app_identity_crypto::{hex_lower, SigningKey};
use cloud_log_storage::{
    open_object, owner_locator, seal_object, sign_metadata, verify_metadata,
    DirectSnapshotManifest, LatestSnapshot, ObjectKey, OwnedDatabase, OwnerInventory,
    StreamRegistry,
};
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use fold_db::fold_db_core::FoldDB;
use mutation_log::{EntryId, NodeKey, SignerStream, SnapshotThrough, StreamId, CREATION_STREAM};
use relay_protocol::{decode_hex32, MANIFEST_LIMIT};

use super::snapshot_manifest::{self as native, Manifest};
use crate::log_sync::direct_r2::{lookup, DirectRead};

pub(in crate::log_sync) mod bootstrap;
pub(in crate::log_sync) mod files;
pub(in crate::log_sync) mod genesis;
pub(in crate::log_sync) mod owner;
pub(in crate::log_sync) mod publish;

pub(in crate::log_sync) struct SnapshotScope<'a> {
    seed: &'a [u8; 32],
    locator: String,
    signer: SigningKey,
    directory: std::sync::OnceLock<bool>,
}

impl<'a> SnapshotScope<'a> {
    pub(in crate::log_sync) fn from_seed(seed: &'a [u8; 32]) -> Self {
        Self {
            seed,
            locator: owner_locator(seed),
            signer: SigningKey::from_bytes(seed),
            directory: std::sync::OnceLock::new(),
        }
    }

    pub(in crate::log_sync) fn owner(&self) -> NodeKey {
        NodeKey::from_bytes(self.signer.verifying_key().to_bytes())
    }

    fn require_format(&self, bytes: &[u8]) -> Result<(), String> {
        let directory = lookup::is_directory(bytes);
        if *self.directory.get_or_init(|| directory) != directory {
            return Err("direct R2 inventory and database navigation formats disagree".into());
        }
        Ok(())
    }

    pub(in crate::log_sync) fn uses_directory(&self) -> bool {
        self.directory.get() == Some(&true)
    }

    /// Recover the owned database inventory from the node seed without a relay read grant.
    pub(in crate::log_sync) async fn discover(
        &self,
        reader: &DirectRead,
    ) -> Result<Option<OwnerInventory>, String> {
        let path = ObjectKey::owner_inventory(&self.locator)?;
        let crate::log_sync::direct_r2::Fetch::Found(raw) =
            reader.get(&path, MANIFEST_LIMIT as usize).await?
        else {
            return Ok(None);
        };
        self.require_format(&raw.bytes)?;
        let inventory =
            lookup::inventory(&raw.bytes, &path, self.seed, &self.signer.verifying_key())?;
        Ok(Some(inventory))
    }

    fn read_metadata<T: serde::de::DeserializeOwned>(
        &self,
        path: &ObjectKey,
        key: &[u8; 32],
        bytes: &[u8],
    ) -> Result<T, String> {
        let opened = open_object(path, key, bytes).map_err(|error| error.to_string())?;
        verify_metadata(path, &self.signer.verifying_key(), &opened)
    }

    fn write_metadata<T: serde::Serialize>(
        &self,
        path: &ObjectKey,
        key: &[u8; 32],
        data: &T,
    ) -> Result<Vec<u8>, String> {
        let plain = sign_metadata(path, &self.signer, data).map_err(|error| error.to_string())?;
        let sealed =
            seal_object(path, key, &plain, rand::random()).map_err(|error| error.to_string())?;
        if sealed.len() as u64 > MANIFEST_LIMIT {
            return Err("direct R2 snapshot metadata exceeds the byte limit".into());
        }
        Ok(sealed)
    }
}

pub(in crate::log_sync) struct SelectedSnapshot {
    pub(in crate::log_sync) latest: LatestSnapshot,
    pub(in crate::log_sync) manifest: DirectSnapshotManifest,
    pub(in crate::log_sync) roster: StreamRegistry,
    pub(in crate::log_sync) latest_etag: Option<String>,
}

fn validate_native(manifest: &DirectSnapshotManifest) -> Result<(), String> {
    if manifest.files.len() > relay_protocol::MAX_MANIFEST_FILES {
        return Err("a direct R2 snapshot lists too many files".into());
    }
    native::validate_native(&Manifest::new(String::new(), manifest.files.clone()))
}

fn db_key(seed: &[u8; 32], id: &str) -> Result<impl std::ops::Deref<Target = [u8; 32]>, String> {
    let database = decode_hex32(id).ok_or("invalid direct R2 database id")?;
    Ok(fold_db::crypto::unified::read_key(seed, &database))
}

impl SnapshotScope<'_> {
    /// Verify the staged store's persisted signed creation, without any relay lookup.
    /// Use only after opening the staged native store, before adoption or publication.
    pub(in crate::log_sync) async fn verify_staged_creation(
        &self,
        owned: &OwnedDatabase,
        store: &FoldDB,
    ) -> Result<mutation_log::SignedEntry, String> {
        let id = mutation_log::DatabaseId::from_hex(&owned.database_id)
            .map_err(|_| "invalid direct R2 database id")?;
        let entry = super::cited::creation(store)
            .await?
            .ok_or("direct R2 staged store has no signed creation")?;
        let verified = mutation_log::verify_creation(&id, &entry)
            .map_err(|_| "direct R2 staged store has an invalid signed creation")?;
        if verified.owner != self.owner() || entry.id().to_hex() != owned.creation_id {
            return Err("direct R2 staged store does not belong to the recovered creation".into());
        }
        Ok(entry)
    }

    /// Resolve signed metadata before touching the local store. Existing installations
    /// pass the last authenticated latest as a rollback floor.
    pub(in crate::log_sync) async fn select(
        &self,
        reader: &DirectRead,
        owned: &OwnedDatabase,
        previous: Option<&LatestSnapshot>,
    ) -> Result<Option<SelectedSnapshot>, String> {
        let id = &owned.database_id;
        let key = db_key(self.seed, id)?;
        let path = ObjectKey::latest(&self.locator, id)?;
        let crate::log_sync::direct_r2::Fetch::Found(raw) =
            reader.get(&path, MANIFEST_LIMIT as usize).await?
        else {
            if previous.is_some() {
                return Err("direct R2 latest disappeared after a verified selection".into());
            }
            return Ok(None);
        };
        self.require_format(&raw.bytes)?;
        let latest = lookup::latest(&raw.bytes, &path, &key, &self.signer.verifying_key())?;
        if latest.creation_id != owned.creation_id {
            return Err("direct R2 latest is not from the recovered database creation".into());
        }
        if previous.is_some_and(|prior| {
            latest.creation_id != prior.creation_id
                || latest.generation != prior.generation
                || latest.revision < prior.revision
                || (latest.revision == prior.revision && latest != *prior)
        }) {
            return Err("direct R2 latest regressed, forked or changed generation".into());
        }
        let max = usize::try_from(latest.manifest_bytes)
            .ok()
            .filter(|bytes| (*bytes as u64) <= MANIFEST_LIMIT)
            .ok_or("direct R2 latest names an oversized manifest")?;
        let path = ObjectKey::snapshot_manifest(
            &self.locator,
            id,
            &latest.generation,
            &latest.manifest_id,
        )?;
        let crate::log_sync::direct_r2::Fetch::Found(data) = reader.get(&path, max).await? else {
            return Err("direct R2 latest names a missing manifest".into());
        };
        latest.verify_manifest_bytes(&data.bytes)?;
        let manifest: DirectSnapshotManifest = self.read_metadata(&path, &key, &data.bytes)?;
        latest.verify_manifest_identity(&manifest)?;
        validate_native(&manifest)?;
        let streams = ObjectKey::streams(&self.locator, id)?;
        let crate::log_sync::direct_r2::Fetch::Found(data) =
            reader.get(&streams, MANIFEST_LIMIT as usize).await?
        else {
            return Err("direct R2 snapshot has no signed stream registry".into());
        };
        self.require_format(&data.bytes)?;
        let roster = lookup::roster(&data.bytes, &streams, &key, &self.signer.verifying_key())?;
        check_roster(&manifest, &roster, self.owner())?;
        Ok(Some(SelectedSnapshot {
            latest,
            manifest,
            roster,
            latest_etag: raw.etag,
        }))
    }
}

fn check_roster(
    manifest: &DirectSnapshotManifest,
    roster: &StreamRegistry,
    owner: NodeKey,
) -> Result<(), String> {
    roster.validate()?;
    let owner = owner.to_hex();
    if roster.creation_id != manifest.creation_id
        || roster.generation != manifest.generation
        || roster.revision < manifest.roster_revision
        || !roster.streams.iter().any(|stream| stream.signer == owner)
    {
        return Err("direct R2 snapshot and signed owner stream registry disagree".into());
    }
    if roster.revision == manifest.roster_revision {
        return manifest.validate_capture(roster);
    }
    // Later registration is allowed, but the owner-only milestone never forgets a registered stream.
    let mut at_cut = roster.clone();
    at_cut.revision = manifest.roster_revision;
    at_cut.streams.retain(|stream| {
        manifest
            .cursors
            .iter()
            .any(|row| row.stream == stream.stream)
    });
    manifest.validate_capture(&at_cut)
}

/// Verify rows from the native store at the frozen or staged image boundary. Never
/// derive a signed-log time from a row whose position and hash do not match the checkpoint.
pub(in crate::log_sync) fn native_positions(
    manifest: &DirectSnapshotManifest,
    roster: &StreamRegistry,
    owner: NodeKey,
    heads: &[(String, ReplayStreamHead)],
) -> Result<Vec<SnapshotThrough>, String> {
    check_roster(manifest, roster, owner)?;
    let rows: BTreeMap<_, _> = heads
        .iter()
        .filter(|(_, head)| head.seq != 0)
        .map(|(name, head)| (name.as_str(), head))
        .collect();
    let owner_hex = owner.to_hex();
    let creation = format!("{owner_hex}:{}", CREATION_STREAM.to_hex());
    let creation_head = rows.get(creation.as_str());
    if creation_head.is_some_and(|row| row.seq != 1 || row.hash != manifest.creation_id) {
        return Err("direct R2 staged store has a mismatched creation head".into());
    }
    let mut positions = Vec::new();
    for cursor in &manifest.cursors {
        let stream = StreamId::from_hex(&cursor.stream).map_err(|_| "invalid direct R2 stream")?;
        let name = format!("{owner_hex}:{}", cursor.stream);
        let held = rows.get(name.as_str());
        let Some(hash) = &cursor.last_entry_id else {
            if held.is_some() {
                return Err("direct R2 staged store contains an unexpected head".into());
            }
            continue;
        };
        let seq = cursor
            .next_mutation_seq
            .checked_sub(1)
            .ok_or("invalid direct R2 cursor")?;
        let head = held
            .filter(|head| head.seq == seq && head.hash == *hash)
            .ok_or("direct R2 native head disagrees with a signed cursor")?;
        let entry = EntryId::from_hex(hash).map_err(|_| "invalid direct R2 cursor hash")?;
        positions.push(SnapshotThrough::new(
            owner,
            SignerStream {
                signer: owner,
                stream,
            },
            seq,
            entry,
            head.time_ms,
        ));
    }
    if positions.len() + usize::from(creation_head.is_some()) != rows.len() {
        return Err("direct R2 native image carries an unlisted stream head".into());
    }
    Ok(positions)
}

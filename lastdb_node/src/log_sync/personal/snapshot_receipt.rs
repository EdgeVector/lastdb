//! An optional encrypted snapshot file for earlier interrupted uploads. A later
//! signed snapshot must cover the one carrying this file before any owner device
//! may retire the objects. The ordinary live snapshot and tail checks still apply.

use super::attachment_index::{self as index, digest};
use super::snapshot_manifest::{self as manifest, FileEntry, Manifest, MANIFEST_LIMIT};
use super::{recovery_inventory, Ctx};
use crate::log_sync::relay::RelayClient;
use fold_db::crypto::unified::{derive, open, seal};
use mutation_log::{NodeKey, SnapshotThrough};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use zeroize::Zeroizing;

pub(super) const PATH: &str = "recovery/replaced-v1";
pub(super) const LIMIT: usize = 1024 * 1024;
const MAX_OBJECTS: usize = 4096;
const INVALID: &str = "invalid snapshot replacement receipt";
type Objects = BTreeMap<String, u64>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Attempts {
    through: Vec<SnapshotThrough>,
    objects: Objects,
}

fn snapshot_file(file: &FileEntry) -> bool {
    manifest::is_native(&file.path)
        || matches!(
            file.path.as_str(),
            PATH | index::PATH | recovery_inventory::PATH
        )
}

impl Attempts {
    /// Only specific snapshot uploads absent before PUT are eligible. File
    /// attachments and mutation logs never enter this inventory.
    pub(super) fn begin(
        list: &Manifest,
        through: &[SnapshotThrough],
        held: &Objects,
        prior: Option<Self>,
    ) -> Result<Self, String> {
        let mut objects = prior.map_or_else(Objects::new, |attempt| attempt.objects);
        for file in &list.files {
            if snapshot_file(file) && !held.contains_key(&file.blob_id) {
                objects.insert(file.blob_id.clone(), file.bytes);
            }
        }
        let raw = list.upload_bytes()?;
        let id = digest(&raw);
        if !held.contains_key(&id) {
            objects.insert(id, raw.len() as u64);
        }
        Ok(Self {
            through: through.to_vec(),
            objects,
        })
    }

    /// Check the locally staged claims against the exact upload. Only the
    /// separately authenticated receipt may name objects from an earlier cut.
    pub(super) fn validate(
        &self,
        list: &Manifest,
        through: &[SnapshotThrough],
    ) -> Result<(), String> {
        let expected = Self::begin(list, through, &Objects::new(), None)?;
        if self.through != through
            || self
                .objects
                .iter()
                .any(|(id, n)| expected.objects.get(id) != Some(n))
        {
            return Err(INVALID.into());
        }
        Ok(())
    }
}

pub(super) struct Receipt {
    key: Zeroizing<[u8; 32]>,
    binding: String,
    owner: NodeKey,
}

impl Receipt {
    pub(super) fn new(ctx: &Ctx<'_>) -> Self {
        Self {
            key: derive(ctx.sealer.content_key(), PATH, ctx.database.as_bytes()),
            binding: format!(
                "{PATH}/{}/{}",
                ctx.database_id,
                ctx.creation_entry_id.to_hex()
            ),
            owner: ctx.owner_key(),
        }
    }

    /// Validate the whole receipt before exposing any digest to a sweep.
    pub(super) fn verify(
        &self,
        list: &Manifest,
        entry: &FileEntry,
        through: &[SnapshotThrough],
        raw: &[u8],
    ) -> Result<Attempts, String> {
        if raw.len() > LIMIT || entry.bytes != raw.len() as u64 || entry.blob_id != digest(raw) {
            return Err(INVALID.into());
        }
        let plain =
            Zeroizing::new(open(&self.key, self.binding.as_bytes(), raw).map_err(|_| INVALID)?);
        let receipt: Attempts = serde_json::from_slice(&plain).map_err(|_| INVALID)?;
        if receipt.through != through
            || receipt.objects.is_empty()
            || receipt.objects.len() > MAX_OBJECTS
            || receipt
                .objects
                .iter()
                .any(|(id, len)| !relay_protocol::is_hex64(id) || *len == 0)
            || list
                .files
                .iter()
                .any(|file| !snapshot_file(file) && receipt.objects.contains_key(&file.blob_id))
        {
            return Err(INVALID.into());
        }
        Ok(receipt)
    }

    /// When a different cut supersedes an interrupted one, include only
    /// uploads whose exact lengths and digests the relay now confirms.
    pub(super) fn include(
        &self,
        list: &mut Manifest,
        through: &[SnapshotThrough],
        held: &Objects,
        prior: &mut Attempts,
        carried: Option<Attempts>,
    ) -> Result<Vec<u8>, String> {
        let mut objects = std::mem::take(&mut prior.objects);
        if !prior
            .through
            .iter()
            .all(|old| through.iter().any(|at| at.covers(old, self.owner)))
        {
            return Ok(Vec::new());
        }
        if let Some(previous) = carried {
            objects.extend(previous.objects);
        }
        objects.retain(|id, bytes| held.get(id) == Some(bytes));
        // Keep reused snapshot objects in the receipt and the local retry
        // plan. Another interruption can leave them obsolete on a third cut.
        // The sweep separately protects the current signed files and tail.
        for file in &list.files {
            if !snapshot_file(file) {
                objects.remove(&file.blob_id);
            } else if objects.get(&file.blob_id) == Some(&file.bytes) {
                prior.objects.insert(file.blob_id.clone(), file.bytes);
            }
        }
        if objects.is_empty() {
            return Ok(Vec::new());
        }
        if list.files.len() >= relay_protocol::MAX_MANIFEST_FILES {
            return Ok(omit());
        }
        if objects.len() > MAX_OBJECTS {
            tracing::warn!(target: "lastdbd::log_sync", "retaining excess interrupted uploads");
            objects = objects.into_iter().take(MAX_OBJECTS).collect();
        }
        let receipt = Attempts {
            through: through.to_vec(),
            objects,
        };
        let bytes = Zeroizing::new(serde_json::to_vec(&receipt).map_err(|_| INVALID)?);
        let raw = seal(&self.key, self.binding.as_bytes(), &bytes).map_err(|_| INVALID)?;
        if raw.len() > LIMIT {
            return Ok(omit());
        }
        let pos = list
            .files
            .partition_point(|entry| entry.path.as_str() < PATH);
        list.files.insert(
            pos,
            FileEntry {
                path: PATH.to_owned(),
                blob_id: digest(&raw),
                bytes: raw.len() as u64,
            },
        );
        // The base manifest was already validated. Even a combined byte
        // count overflow from this optional entry must leave it publishable.
        if !list
            .upload_bytes()
            .is_ok_and(|bytes| bytes.len() as u64 <= MANIFEST_LIMIT)
        {
            list.files.remove(pos);
            return Ok(omit());
        }
        Ok(raw)
    }
}

fn omit() -> Vec<u8> {
    tracing::warn!(target: "lastdbd::log_sync", "snapshot has no room for cleanup evidence, retaining interrupted uploads");
    Vec::new()
}

/// Only called for an authenticated predecessor covered by a later snapshot.
/// Another device can already have retired this receipt. A transport failure
/// or malformed receipt must instead stop the sweep before trim.
pub(super) async fn collect(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    list: &Manifest,
    through: &[SnapshotThrough],
    held: &Objects,
    candidates: &mut BTreeSet<String>,
) -> Result<(), String> {
    let Some(file) = list.files.iter().find(|file| file.path == PATH) else {
        return Ok(());
    };
    if file.bytes == 0 || file.bytes > LIMIT as u64 {
        return Err(INVALID.into());
    }
    let Some(length) = held.get(&file.blob_id) else {
        return Ok(());
    };
    if *length != file.bytes {
        return Err(INVALID.into());
    }
    let Some(raw) = client
        .snapshot_object(&ctx.database_id, &file.blob_id, file.bytes)
        .await?
    else {
        return Ok(());
    };
    let attempt = Receipt::new(ctx).verify(list, file, through, &raw)?;
    candidates.extend(
        attempt
            .objects
            .into_iter()
            .filter_map(|(digest, len)| (held.get(&digest) == Some(&len)).then_some(digest)),
    );
    Ok(())
}

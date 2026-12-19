//! Evidence for a snapshot interrupted before it could publish. Only the
//! original uploader has it. On a changed cut, the new manifest's unique
//! upload ID commits to a randomized encrypted receipt. Thus the signed
//! snapshot must cover the old positions AND bind the exact retirement list.
//! No listing, retry cache or unbound receipt is sufficient on its own.

use super::attachment_index::{digest, PREFIX};
use super::snapshot_manifest::{Manifest, MANIFEST_LIMIT};
use super::snapshot_state::file_of;
use super::Ctx;
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;
use fold_db::crypto::unified::{derive, open, seal};
use mutation_log::{NodeKey, SnapshotThrough};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use zeroize::Zeroizing;

type Objects = BTreeMap<String, u64>;
const PURPOSE: &str = "snapshot-replaced-v1";
const LIMIT: usize = 16 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub(super) struct Attempts {
    through: Vec<SnapshotThrough>,
    objects: Objects,
}

impl Attempts {
    fn covered(&self, through: &[SnapshotThrough], owner: NodeKey) -> bool {
        self.through
            .iter()
            .all(|old| through.iter().any(|at| at.covers(old, owner)))
    }

    /// Record only absent snapshot objects about to be uploaded. Never
    /// include an attachment, a log segment or an existing shared object.
    pub(super) fn begin(
        list: &Manifest,
        through: &[SnapshotThrough],
        held: &Objects,
        prior: Option<Self>,
    ) -> Result<Self, String> {
        let mut objects = prior.map_or_else(Objects::new, |attempt| attempt.objects);
        for file in &list.files {
            if !file.path.starts_with(PREFIX) && !held.contains_key(&file.blob_id) {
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
}

pub(super) struct Receipt {
    path: PathBuf,
    key: Zeroizing<[u8; 32]>,
    binding: String,
    owner: NodeKey,
}

impl Receipt {
    pub(super) fn new(ctx: &Ctx<'_>, client: &RelayClient) -> Self {
        let binding = format!(
            "{PURPOSE}/{}/{}/{}",
            ctx.database_id,
            ctx.creation_entry_id.to_hex(),
            client.base
        );
        let name = format!("{PURPOSE}-{}", digest(binding.as_bytes()));
        Self {
            path: file_of(&ctx.host.home, &ctx.database_id, &name),
            key: derive(ctx.sealer.content_key(), PURPOSE, ctx.database.as_bytes()),
            binding,
            owner: ctx.owner_key(),
        }
    }

    fn read(&self) -> Option<(String, Attempts)> {
        let raw = disk::read_limited(&self.path, LIMIT).ok()??;
        let plain = Zeroizing::new(open(&self.key, self.binding.as_bytes(), &raw).ok()?);
        Some((digest(&raw), serde_json::from_slice(&plain).ok()?))
    }

    /// This cut supersedes a different upload. Only carry forward objects
    /// the relay actually committed at the exact planned digest and length.
    pub(super) fn bind(
        &self,
        list: &mut Manifest,
        through: &[SnapshotThrough],
        held: &Objects,
        prior: Attempts,
    ) -> Result<(), String> {
        let mut objects = Objects::new();
        for attempt in std::iter::once(prior).chain(self.read().map(|(_, a)| a)) {
            if attempt.covered(through, self.owner) {
                objects.extend(attempt.objects);
            }
        }
        objects.retain(|id, bytes| held.get(id) == Some(bytes));
        // Keep even reused files until publication. Another interruption
        // can make those files obsolete on a third cut. The normal sweep
        // excludes everything still referenced by the published cut or tail.
        if objects.is_empty() {
            return Ok(());
        }
        let receipt = Attempts {
            through: through.to_vec(),
            objects,
        };
        let bytes = Zeroizing::new(
            serde_json::to_vec(&receipt).map_err(|_| "cannot encode interrupted uploads")?,
        );
        let raw = seal(&self.key, self.binding.as_bytes(), &bytes)
            .map_err(|_| "cannot seal interrupted uploads")?;
        if raw.len() > LIMIT {
            return Err("too many interrupted snapshot objects".into());
        }
        list.upload_id = digest(&raw);
        if list.upload_bytes()?.len() as u64 > MANIFEST_LIMIT {
            return Err("the snapshot manifest exceeds the allowed size".into());
        }
        disk::write_private(&self.path, &raw).map_err(|_| "cannot save interrupted uploads".into())
    }

    /// Called only with a manifest fetched and checked against a signed
    /// snapshot. All candidates still pass the normal live-tail and head fences.
    pub(super) fn collect(
        &self,
        list: &Manifest,
        through: &[SnapshotThrough],
        held: &Objects,
        candidates: &mut BTreeSet<String>,
    ) -> Option<String> {
        if !relay_protocol::is_hex64(&list.upload_id) {
            return None;
        }
        if let Some((id, attempt)) = self.read() {
            if id == list.upload_id && attempt.through == through {
                candidates.extend(attempt.objects.into_iter().filter_map(|(digest, len)| {
                    (held.get(&digest) == Some(&len)).then_some(digest)
                }));
                return Some(id);
            }
        }
        None
    }

    pub(super) fn saved(&self, expected: &str) {
        if self.read().is_some_and(|(id, _)| id == expected) {
            let _ = disk::remove_private(&self.path);
        }
    }
}

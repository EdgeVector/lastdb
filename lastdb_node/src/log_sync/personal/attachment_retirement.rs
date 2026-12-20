//! Retire private copies using the owner's published snapshot and signed
//! history. A provider's listing or deletion response cannot establish
//! which versions the database still needs.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use fold_db::crypto::unified::{derive, open, seal};
use mutation_log::{EntryId, Operation, SignedEntry};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use super::snapshot_manifest::Manifest;
use super::snapshot_state::{self, SNAPSHOT};
use super::sweep_view::Seen;
use super::{
    attachment_cache, attachment_index, attachment_links, attachment_name, file_store,
    snapshot_entry, snapshot_lane as lane, snapshot_pending, Ctx,
};
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;

// Optional local evidence must never displace the cloud sweep's digest list.
const PURPOSE: &str = "sweep-attachments-v1";
const MAX_FILES: usize = 8192;
const LIMIT: usize = 2 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct Attachment {
    name: String,
    bytes: u64,
}

#[derive(Default)]
pub(super) struct Covered {
    pub(super) digests: BTreeSet<String>,
    files: BTreeMap<String, Attachment>,
}

impl Covered {
    pub(super) fn merge(&mut self, other: Self) {
        self.digests.extend(other.digests);
        let room = MAX_FILES.saturating_sub(self.files.len());
        self.files.extend(other.files.into_iter().take(room));
    }

    /// Only call for a fully covered storage item in a verified interval.
    pub(super) fn entry(&mut self, ctx: &Ctx<'_>, entry: &SignedEntry) {
        let SignedEntry::Data { body, .. } = entry else {
            return;
        };
        let Some(digest) = body.file.map(|id| id.to_hex()) else {
            return;
        };
        if self.files.len() < MAX_FILES {
            if let Ok((name, bytes)) = attachment_name::for_entry(&ctx.sealer, entry) {
                self.files.insert(digest, Attachment { name, bytes });
            }
        }
    }

    /// The old signed index authenticates the transferred bytes. The native
    /// row's sealed digest can differ, so never use it as the transfer ID.
    pub(super) async fn manifest(&mut self, ctx: &Ctx<'_>, client: &RelayClient, list: &Manifest) {
        if !client.uses_named_files()
            || list.version != attachment_index::VERSION
            || self.files.len() >= MAX_FILES
        {
            return;
        }
        let Ok(Some((rows, _))) =
            attachment_index::load(client, &ctx.database_id, ctx.sealer.content_key(), list).await
        else {
            // Another owner may already have cleaned up this superseded index.
            return;
        };
        for row in rows {
            if self.files.len() >= MAX_FILES {
                break;
            }
            let source = row.source;
            if let Some(name) = source.file_name {
                self.files.insert(
                    source.blob_id,
                    Attachment {
                        name,
                        bytes: source.bytes,
                    },
                );
            }
        }
    }

    /// A previous pass may have finished cloud cleanup while a local file
    /// was busy. Carry only its authenticated local evidence across cuts.
    pub(super) fn resume_local(&mut self, ctx: &Ctx<'_>, client: &RelayClient, head: EntryId) {
        if let Some(previous) = load(ctx, client, head) {
            for (digest, file) in previous {
                if self.files.len() >= MAX_FILES {
                    break;
                }
                self.files.entry(digest).or_insert(file);
            }
        }
    }
}

fn binding(ctx: &Ctx<'_>, client: &RelayClient, head: EntryId) -> String {
    format!(
        "{PURPOSE}/{}/{}/{}/{}",
        ctx.database_id,
        ctx.creation_entry_id.to_hex(),
        head.to_hex(),
        client.base
    )
}

fn load(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    head: EntryId,
) -> Option<BTreeMap<String, Attachment>> {
    if !client.uses_named_files() {
        return None;
    }
    let path = snapshot_state::file_of(&ctx.host.home, &ctx.database_id, PURPOSE);
    let stored = disk::read_limited(&path, LIMIT).ok()??;
    let key = derive(ctx.sealer.content_key(), PURPOSE, ctx.database.as_bytes());
    let decoded = open(&key, binding(ctx, client, head).as_bytes(), &stored).ok()?;
    let files: BTreeMap<String, Attachment> = serde_json::from_slice(&decoded).ok()?;
    (files.len() <= MAX_FILES).then_some(files)
}

#[derive(Default)]
pub(super) struct Retirement {
    head: Option<EntryId>,
    files: BTreeMap<String, Attachment>,
    pub(super) live: BTreeSet<String>,
    changed: bool,
}

/// The cloud index omits missing files. Their verified local copies can
/// still repair the record. Protect aliases as well as the preferred source.
#[derive(Default)]
struct LocalFiles {
    protected: BTreeSet<String>,
    unresolved: BTreeSet<u64>,
}

impl LocalFiles {
    fn keep(&mut self, source: attachment_index::Source) {
        self.protected.insert(source.blob_id);
        if let Some(name) = source.file_name {
            self.protected.insert(name);
        }
    }

    fn permits(&self, digest: &str, file: &Attachment) -> bool {
        !self.protected.contains(digest)
            && !self.protected.contains(&file.name)
            && !self.unresolved.contains(&file.bytes)
    }

    async fn read(ctx: &Ctx<'_>, seen: &Seen<'_>, sizes: BTreeSet<u64>) -> Option<(u64, Self)> {
        let database = ctx.host.databases.find(&ctx.database_id)?.ok()?;
        if !Arc::ptr_eq(&ctx.store, &database.store) || !ctx.host.databases.is_serving(&database) {
            return None;
        }
        let runtime = ctx.runtime.clone();
        let frontier = runtime.published_frontier();
        let heads = runtime.stream_head_rows().await.ok()?;
        let through = snapshot_entry::through_of(ctx, &heads).ok()?;
        if !seen
            .through
            .iter()
            .all(|prior| through.iter().any(|now| now.covers(prior, ctx.owner_key())))
        {
            return None;
        }
        let home = ctx.host.home.clone();
        let db = ctx.database_id.clone();
        let key = Zeroizing::new(*ctx.sealer.content_key());
        tokio::task::spawn_blocking(move || {
            let data = crate::host::owned::Tables::data_dir(&home, &db);
            let mut restored = attachment_links::restored_at(&data, &db, &key).ok()?;
            let mut local = Self::default();
            for item in runtime.retirement_file_refs(frontier).ok()? {
                let bytes = item
                    .marker
                    .size_bytes
                    .checked_add(disk_format::versions::ENVELOPE_OVERHEAD)?;
                if !sizes.contains(&bytes) {
                    continue;
                }
                let position = item.stamp.map(|stamp| attachment_index::Position {
                    signer: stamp.signer,
                    stream: stamp.stream,
                    seq: stamp.seq,
                });
                let path = &item.path;
                let digest = &item.marker.sha256;
                let mut resolved = false;
                if let Some(pos) = &position {
                    if let Some((sha, source)) =
                        attachment_cache::by_position(&home, &db, &key, pos).ok()?
                    {
                        if &sha != digest || source.bytes != bytes {
                            return None;
                        }
                        local.keep(source);
                        resolved = true;
                    }
                }
                for row in [
                    restored.remove(path),
                    attachment_cache::recovered(&home, &db, &key, path, position.as_ref()).ok()?,
                    attachment_cache::seed_for(&home, &db, &key, path, digest).ok()?,
                ]
                .into_iter()
                .flatten()
                {
                    if row.source.bytes == bytes
                        && row.content_sha256.as_ref().is_none_or(|sha| sha == digest)
                    {
                        local.keep(row.source);
                        resolved = true;
                    }
                }
                if !resolved {
                    // A legacy reference may lack an address. Only an object of
                    // the same sealed length could possibly restore this file.
                    local.unresolved.insert(bytes);
                }
            }
            Some((frontier, local))
        })
        .await
        .ok()?
    }
}

impl Retirement {
    pub(super) fn deferred(&self) -> bool {
        !self.files.is_empty()
    }

    pub(super) fn include_upload(&mut self, source: attachment_index::Source) {
        if let Some(name) = source.file_name {
            self.files.insert(
                source.blob_id,
                Attachment {
                    name,
                    bytes: source.bytes,
                },
            );
        }
    }

    pub(super) fn resume(&mut self, ctx: &Ctx<'_>, client: &RelayClient, head: EntryId) {
        if self.head != Some(head) {
            self.head = Some(head);
            self.files = load(ctx, client, head).unwrap_or_default();
        }
    }

    pub(super) fn capture(
        &mut self,
        ctx: &Ctx<'_>,
        client: &RelayClient,
        head: EntryId,
        mut covered: Covered,
    ) -> BTreeSet<String> {
        self.head = Some(head);
        covered.resume_local(ctx, client, head);
        self.files = covered.files;
        self.changed = !self.files.is_empty();
        self.save(ctx, client);
        covered.digests
    }

    /// Failure to persist the optional local evidence leaves a local copy.
    /// It must not prevent an independently proven cloud retirement.
    pub(super) fn save(&mut self, ctx: &Ctx<'_>, client: &RelayClient) {
        if !self.changed {
            return;
        }
        let Some(head) = self.head else { return };
        let path = snapshot_state::file_of(&ctx.host.home, &ctx.database_id, PURPOSE);
        let saved = if self.files.is_empty() {
            disk::remove_private(&path).is_ok()
        } else {
            let key = derive(ctx.sealer.content_key(), PURPOSE, ctx.database.as_bytes());
            let bound = binding(ctx, client, head);
            serde_json::to_vec(&self.files)
                .ok()
                .and_then(|plain| seal(&key, bound.as_bytes(), &plain).ok())
                .is_some_and(|bytes| {
                    bytes.len() <= LIMIT && disk::write_private(&path, &bytes).is_ok()
                })
        };
        self.changed = !saved;
    }

    /// The caller has verified the published snapshot, its attachment index
    /// and every retained stream. Keep any deferred unlink for a later pass.
    pub(super) async fn settle(&mut self, ctx: &Ctx<'_>, client: &RelayClient, seen: &Seen<'_>) {
        if self.files.is_empty() || !client.uses_named_files() || !ctx.may(Operation::BlobDrop) {
            return;
        }
        let before = self.files.len();
        self.files
            .retain(|digest, file| !seen.needs(digest) && !self.live.contains(&file.name));
        self.changed |= self.files.len() != before;
        if self.files.is_empty() {
            return;
        }
        let names: Vec<_> = self.files.values().map(|file| file.name.clone()).collect();
        let root = snapshot_state::dir(&ctx.host.home, &ctx.database_id);
        let Ok(Ok(present)) = tokio::task::spawn_blocking(move || {
            file_store::present(&root, names.iter().map(String::as_str))
        })
        .await
        else {
            return;
        };
        let before = self.files.len();
        self.files.retain(|_, file| present.contains(&file.name));
        self.changed |= self.files.len() != before;
        if self.files.is_empty() {
            return;
        }
        let sizes = self.files.values().map(|file| file.bytes).collect();
        let Some((frontier, local)) = LocalFiles::read(ctx, seen, sizes).await else {
            return;
        };
        let ready: Vec<_> = self
            .files
            .iter()
            .filter(|(digest, file)| local.permits(digest, file))
            .map(|(digest, file)| {
                let listed = seen.listed.get(digest) == Some(&file.bytes);
                (digest.clone(), file.name.clone(), file.bytes, listed)
            })
            .collect();
        let home = ctx.host.home.clone();
        let db = ctx.database_id.clone();
        let runtime = ctx.runtime.clone();
        let pending = snapshot_pending::Cache::new(ctx, client);
        let (settled, removed_while_listed, removed_any) = tokio::task::spawn_blocking(move || {
            let root = snapshot_state::dir(&home, &db);
            let lane_key = lane::key_for(&home, &db);
            let idle = || {
                let status = runtime.accepted_status();
                !status.gap
                    && !status.snapshot_required
                    && !runtime.requires_recovery()
                    && runtime.published_frontier() == frontier
                    && status.head == status.acked
                    && SNAPSHOT.waiting(&home, &db).is_none()
                    && !lane::busy_for(&lane_key)
                    && !pending.is_pending()
            };
            let mut settled = Vec::new();
            let mut removed_while_listed = false;
            let mut removed_any = false;
            for (digest, name, len, listed) in ready {
                if !idle() {
                    break;
                }
                if let Ok(removed) = file_store::retire(&root, &name, &digest, len, idle) {
                    removed_any |= removed;
                    removed_while_listed |= removed && listed;
                    settled.push(digest);
                }
            }
            (settled, removed_while_listed, removed_any)
        })
        .await
        .unwrap_or_default();
        if self.head.is_none() && removed_any {
            tracing::info!(target: "lastdbd::log_sync", category = "confirmed:local_catchup",
                "retired a covered private attachment on snapshot catch-up");
        }
        if removed_while_listed {
            tracing::info!(target: "lastdbd::log_sync", category = "confirmed:local_retirement",
                "retired a private attachment before cloud cleanup");
        }
        for digest in settled {
            self.files.remove(&digest);
            self.changed = true;
        }
    }
}

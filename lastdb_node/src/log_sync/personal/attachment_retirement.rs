//! Local copies follow the owner's signed replacement sweep. Keep the exact
//! attachment addresses before trim, then require both a successful fenced
//! drop and a later complete listing before removing any local bytes.

use std::collections::{BTreeMap, BTreeSet};

use fold_db::crypto::unified::{derive, open, seal};
use mutation_log::{EntryId, Operation, SignedEntry};
use serde::{Deserialize, Serialize};

use super::snapshot_manifest::Manifest;
use super::snapshot_state::{self, SNAPSHOT};
use super::sweep_view::Seen;
use super::{
    attachment_index, attachment_name, file_store, snapshot_lane as lane, snapshot_pending, Ctx,
};
use crate::log_sync::blob_transfer::Dropped;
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
    dropped: bool,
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
    pub(super) fn entry(
        &mut self,
        ctx: &Ctx<'_>,
        entry: &SignedEntry,
        listed: &BTreeMap<String, u64>,
    ) {
        let SignedEntry::Data { body, .. } = entry else {
            return;
        };
        let Some(digest) = body.file.map(|id| id.to_hex()) else {
            return;
        };
        let Some(&bytes) = listed.get(&digest) else {
            return;
        };
        if self.files.len() < MAX_FILES {
            if let Ok(name) = attachment_name::for_entry(&ctx.sealer, entry) {
                self.files.insert(
                    digest,
                    Attachment {
                        name,
                        bytes,
                        dropped: false,
                    },
                );
            }
        }
    }

    /// The old signed index authenticates the transferred bytes. The native
    /// row's sealed digest can differ, so never use it as the transfer ID.
    pub(super) async fn manifest(
        &mut self,
        ctx: &Ctx<'_>,
        client: &RelayClient,
        list: &Manifest,
        listed: &BTreeMap<String, u64>,
    ) {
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
                if listed.get(&source.blob_id) == Some(&source.bytes) {
                    self.files.insert(
                        source.blob_id,
                        Attachment {
                            name,
                            bytes: source.bytes,
                            dropped: false,
                        },
                    );
                }
            }
        }
    }

    pub(super) fn saved(
        ctx: &Ctx<'_>,
        client: &RelayClient,
        head: EntryId,
        digests: BTreeSet<String>,
    ) -> Self {
        let mut files = load(ctx, client, head).unwrap_or_default();
        files.retain(|digest, _| digests.contains(digest));
        Self { digests, files }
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

impl Retirement {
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
        covered: Covered,
    ) -> BTreeSet<String> {
        self.head = Some(head);
        self.files = covered.files;
        // Retry local unlinks deferred by an active upload or a busy inode
        // even if the corresponding cloud sweep already finished.
        if let Some(previous) = load(ctx, client, head) {
            for (digest, file) in previous {
                if file.dropped && self.files.len() < MAX_FILES {
                    self.files.entry(digest).or_insert(file);
                }
            }
        }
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

    /// Only a successful response to the exact, fenced owner batch qualifies.
    pub(super) fn accepted(
        &mut self,
        batch: &[String],
        listed: &BTreeMap<String, u64>,
        answer: Dropped,
    ) {
        if answer.dropped.checked_add(answer.absent) != Some(batch.len() as u64) {
            return;
        }
        self.confirmed(batch, listed);
    }

    /// Digests explicitly acknowledged by a fenced drop, including a batch
    /// the hosted relay completed in the same call as the authorized trim.
    pub(super) fn confirmed(&mut self, batch: &[String], listed: &BTreeMap<String, u64>) {
        for digest in batch {
            if let Some(file) = self.files.get_mut(digest) {
                file.dropped = listed.get(digest) == Some(&file.bytes);
                self.changed = true;
            }
        }
    }

    pub(super) fn finish(&mut self) {
        let before = self.files.len();
        self.files.retain(|_, file| file.dropped);
        self.changed |= self.files.len() != before;
    }

    /// The next pass has checked the current snapshot, its entire retained
    /// tail and a fresh inventory. Never use the earlier listing for this.
    pub(super) async fn settle(&mut self, ctx: &Ctx<'_>, client: &RelayClient, seen: &Seen<'_>) {
        if self.files.is_empty() || !client.uses_named_files() || !ctx.may(Operation::BlobDrop) {
            return;
        }
        let mut ready = Vec::new();
        // A reintroduced digest or filename cancels the earlier drop.
        for (digest, file) in &mut self.files {
            if !file.dropped {
                continue;
            }
            if seen.listed.contains_key(digest)
                || seen.needs(digest)
                || self.live.contains(&file.name)
            {
                file.dropped = false;
                self.changed = true;
            } else {
                ready.push((digest.clone(), file.name.clone(), file.bytes));
            }
        }
        if ready.is_empty() {
            return;
        }
        let home = ctx.host.home.clone();
        let db = ctx.database_id.clone();
        let runtime = ctx.runtime.clone();
        let pending = snapshot_pending::Cache::new(ctx, client);
        let removed = tokio::task::spawn_blocking(move || {
            let root = snapshot_state::dir(&home, &db);
            let lane_key = lane::key_for(&home, &db);
            let idle = || {
                let status = runtime.accepted_status();
                !status.gap
                    && status.head == status.acked
                    && SNAPSHOT.waiting(&home, &db).is_none()
                    && !lane::busy_for(&lane_key)
                    && !pending.is_pending()
            };
            let mut removed = Vec::new();
            for (digest, name, len) in ready {
                if !idle() {
                    break;
                }
                if file_store::retire(&root, &name, &digest, len, idle).is_ok() {
                    removed.push(digest);
                }
            }
            removed
        })
        .await
        .unwrap_or_default();
        for digest in removed {
            self.files.remove(&digest);
            self.changed = true;
        }
    }
}

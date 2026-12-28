//! One durable retry plan, scoped to this relay and database creation. It is
//! only a cache of exact upload bytes, never evidence for dropping a blob.

use super::attachment_index::{self as index, Row};
use super::attachment_publish::{self, Publication};
use super::recovery_inventory;
use super::snapshot_manifest::{self as manifest, Manifest, MANIFEST_LIMIT};
use super::snapshot_receipt::{self, Attempts, Receipt};
use super::snapshot_state::file_of;
use super::Ctx;
use crate::log_sync::relay::RelayClient;
use crate::profile::private_fs as disk;
use fold_db::crypto::unified::{derive, open, open_to_key, seal};
use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use mutation_log::SnapshotThrough;
use os_compat::unix::fs::MetadataExt;
use std::collections::BTreeMap;
use std::path::PathBuf;
use zeroize::Zeroizing;

const PURPOSE: &str = "snapshot-pending-v1";
// Manifest, index, attempted uploads, positions, owner inventory and receipt.
const LIMIT: usize = 3 * MANIFEST_LIMIT as usize + 3 * 1024 * 1024 + snapshot_receipt::LIMIT;
const INVALID: &str = "invalid encrypted snapshot retry plan";

/// A manual retry would normally recut the initial snapshot, changing its
/// native files. Retain a still-usable frozen cut when no writes intervened.
/// Never suppress an explicit reset, a recut after a refusal or gap repair.
pub(super) fn keep_initial(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    request: Option<&str>,
) -> Result<bool, String> {
    let status = ctx.runtime.accepted_status();
    if status.head != 0
        || status.gap
        || super::snapshot_known::has_refusal(&ctx.host.home, &ctx.database_id)
        || super::snapshot_erase::asked(&ctx.host.home, &ctx.database_id, request)
    {
        return Ok(false);
    }
    Cache::new(ctx, client)
        .path
        .try_exists()
        .map_err(|_| "cannot inspect the snapshot retry plan".into())
}

pub(super) struct Plan {
    attempts: Attempts,
    receipt: Vec<u8>,
    carried: Option<Attempts>,
    pub(super) list: Manifest,
    through: Vec<SnapshotThrough>,
    pub(super) recovery: Vec<u8>,
    pub(super) attachments: (Vec<Row>, Vec<u8>),
}

enum Previous {
    Same(Attempts),
    Changed(Attempts, Option<Attempts>),
}

pub(super) struct Prepared {
    previous: Option<Previous>,
    pub(super) cache: Cache,
    pub(super) list: Manifest,
    pub(super) recovery: Vec<u8>,
    pub(super) receipt: Vec<u8>,
    pub(super) attachments: Publication,
}

fn same_files(a: &Manifest, b: &Manifest) -> bool {
    let data = |f: &&manifest::FileEntry| f.path != snapshot_receipt::PATH;
    a.version == b.version && a.files.iter().filter(data).eq(b.files.iter().filter(data))
}

impl Prepared {
    /// An optional receipt does not change the database. An outstanding
    /// retry, however, can be cleared only by its exact published manifest.
    pub(super) fn same_data(&self, last: &Manifest) -> bool {
        if self.attachments.needs_upload() {
            return false;
        }
        match &self.previous {
            Some(Previous::Same(_)) => self.list == *last,
            Some(Previous::Changed(..)) => false,
            None => same_files(&self.list, last),
        }
    }

    pub(super) async fn stage(
        mut self,
        ctx: &Ctx<'_>,
        client: &RelayClient,
        cut: DatabaseSnapshot,
        through: &[SnapshotThrough],
        cached: Option<BTreeMap<String, u64>>,
    ) -> Result<(DatabaseSnapshot, Self, BTreeMap<String, u64>), String> {
        let held = match cached {
            Some(held) => held,
            None => client.blob_list(&ctx.database_id).await?,
        };
        let through = through.to_vec();
        let (mut ready, held) = tokio::task::spawn_blocking(move || {
            let reusable = match self.previous.take() {
                Some(Previous::Same(attempts)) => Some(attempts),
                Some(Previous::Changed(mut prior, carried)) => {
                    self.receipt = self.cache.receipt.include(
                        &mut self.list,
                        &through,
                        &held,
                        &mut prior,
                        carried,
                    )?;
                    Some(prior)
                }
                None => None,
            };
            let attempts = Attempts::begin(&self.list, &through, &held, reusable)?;
            self.cache.save(
                &self.list,
                &through,
                &attempts,
                &self.recovery,
                &self.receipt,
                &self.attachments.bytes,
            )?;
            Ok::<_, String>((self, held))
        })
        .await
        .map_err(|_| "snapshot retry plan write stopped")??;
        let cut = ready.attachments.seed(ctx, client, cut).await?;
        Ok((cut, ready, held))
    }
}

/// Rebuild from the current frozen data and verified relay head. A pending
/// plan can supply reusable ciphertext but cannot select data or positions.
pub(super) async fn prepare(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cut: DatabaseSnapshot,
    head: Option<&mutation_log::SnapshotBody>,
    through: &[SnapshotThrough],
    mut files: Vec<manifest::FileEntry>,
    links: super::attachment_links::Cut,
) -> Result<(DatabaseSnapshot, Prepared), String> {
    let linked = links.linked;
    let cache = Cache::new(ctx, client);
    let db = ctx.database_id.clone();
    let key = Zeroizing::new(*ctx.sealer.content_key());
    let (cache, pending) = tokio::task::spawn_blocking(move || {
        let pending = cache.load(&db, &key)?;
        Ok::<_, String>((cache, pending))
    })
    .await
    .map_err(|_| "snapshot retry plan read stopped")??;
    let mut pending = pending.filter(|plan| plan.valid_recovery(ctx));
    let recovery =
        recovery_inventory::include(ctx, client, head, &mut files, pending.as_ref()).await?;
    let chunked = super::attachment_chunks::live(&links);
    let (cut, attachments) =
        attachment_publish::prepare(ctx, client, cut, head, &mut files, links, pending.as_mut())
            .await?;
    if linked {
        super::attachment_chunks::include(ctx, client, chunked, &attachments.bytes, &mut files)
            .await?;
    }
    let mut list = manifest::for_publication(files, linked)?;
    let mut receipt = Vec::new();
    let previous = pending.map(|plan| {
        if plan.through == through && same_files(&plan.list, &list) {
            list = plan.list;
            receipt = plan.receipt;
            Previous::Same(plan.attempts)
        } else {
            Previous::Changed(plan.attempts, plan.carried)
        }
    });
    Ok((
        cut,
        Prepared {
            previous,
            cache,
            list,
            recovery,
            receipt,
            attachments,
        },
    ))
}

impl Plan {
    // A previous writer's nested owner envelope can be unusable even if
    // the local cache itself opens. Do not pass it to inventory publication.
    fn valid_recovery(&self, ctx: &Ctx<'_>) -> bool {
        if self.recovery.is_empty() {
            return true;
        }
        let bound = format!("{}/{}", recovery_inventory::PATH, ctx.database_id);
        ctx.database_id == ctx.host.owned.default_id()
            && self.recovery.len() <= 1024 * 1024
            && open_to_key(&ctx.identity.signing_key, bound.as_bytes(), &self.recovery)
                .map(Zeroizing::new)
                .is_ok()
    }
}

pub(super) struct Cache {
    path: PathBuf,
    key: Zeroizing<[u8; 32]>,
    binding: String,
    receipt: Receipt,
}

impl Cache {
    pub(super) fn new(ctx: &Ctx<'_>, client: &RelayClient) -> Self {
        let binding = format!(
            "{PURPOSE}/{}/{}/{}",
            ctx.database_id,
            ctx.creation_entry_id.to_hex(),
            client.base
        );
        let name = format!("{PURPOSE}-{}", index::digest(binding.as_bytes()));
        Self {
            path: file_of(&ctx.host.home, &ctx.database_id, &name),
            key: derive(ctx.sealer.content_key(), PURPOSE, ctx.database.as_bytes()),
            binding,
            receipt: Receipt::new(ctx),
        }
    }

    fn load(&self, db: &str, key: &[u8; 32]) -> Result<Option<Plan>, String> {
        let stored = match disk::read_limited(&self.path, LIMIT) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Ok(None),
            Err(error) if error.kind() == std::io::ErrorKind::InvalidData && self.oversized() => {
                return Ok(None);
            }
            Err(_) => return Err("cannot read the snapshot retry plan".into()),
        };
        // Only the bytes are optional. A read failure or unsafe path must
        // still stop publication, as must any failure to save the fresh plan.
        Ok(self.decode(db, key, &stored).ok())
    }

    // The private reader reports the same error for excessive length and
    // unsafe metadata. Ignore only excess length on a private regular file.
    fn oversized(&self) -> bool {
        std::fs::symlink_metadata(&self.path).is_ok_and(|meta| {
            meta.is_file()
                && meta.len() > LIMIT as u64
                && meta.mode() & 0o077 == 0
                && meta.nlink() == 1
                && meta.uid() == rustix::process::geteuid().as_raw()
        })
    }

    fn decode(&self, db: &str, key: &[u8; 32], stored: &[u8]) -> Result<Plan, String> {
        let plain =
            Zeroizing::new(open(&self.key, self.binding.as_bytes(), stored).map_err(|_| INVALID)?);
        let (prefix, payload) = plain.split_first_chunk::<4>().ok_or(INVALID)?;
        let (header, rest) = payload
            .split_at_checked(u32::from_be_bytes(*prefix) as usize)
            .ok_or(INVALID)?;
        let (list, through, attempts): (Manifest, Vec<SnapshotThrough>, Attempts) =
            serde_json::from_slice(header).map_err(|_| INVALID)?;
        manifest::validate_native(&list)?;
        if uuid::Uuid::parse_str(&list.upload_id).is_err()
            || list.upload_bytes()?.len() as u64 > MANIFEST_LIMIT
        {
            return Err(INVALID.into());
        }
        attempts.validate(&list, &through)?;
        let recovery = list
            .files
            .iter()
            .find(|file| file.path == recovery_inventory::PATH);
        let n = recovery.map_or(0, |file| file.bytes);
        let (recovery_bytes, bytes) = rest
            .split_at_checked(usize::try_from(n).map_err(|_| INVALID)?)
            .ok_or(INVALID)?;
        if recovery.is_some_and(|file| index::digest(recovery_bytes) != file.blob_id) {
            return Err(INVALID.into());
        }
        let receipt = list
            .files
            .iter()
            .find(|file| file.path == snapshot_receipt::PATH);
        let n = receipt.map_or(0, |file| file.bytes);
        let (receipt_bytes, bytes) = bytes
            .split_at_checked(usize::try_from(n).map_err(|_| INVALID)?)
            .ok_or(INVALID)?;
        let carried = receipt
            .map(|file| self.receipt.verify(&list, file, &through, receipt_bytes))
            .transpose()?;
        let attachments = if list.version == index::VERSION {
            let rows = index::verify(db, key, &list, bytes)?;
            (rows, bytes.to_vec())
        } else if bytes.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            return Err(INVALID.into());
        };
        Ok(Plan {
            attempts,
            receipt: receipt_bytes.to_vec(),
            carried,
            list,
            through,
            recovery: recovery_bytes.to_vec(),
            attachments,
        })
    }

    /// Persist before the first PUT. Keep binary ciphertext out of JSON arrays:
    /// a length-prefixed header, then recovery, optional receipt and index bytes.
    pub(super) fn save(
        &self,
        list: &Manifest,
        through: &[SnapshotThrough],
        attempts: &Attempts,
        recovery: &[u8],
        receipt: &[u8],
        attachments: &[u8],
    ) -> Result<(), String> {
        let mut plain = Zeroizing::new(vec![0; 4]);
        serde_json::to_writer(&mut *plain, &(list, through, attempts)).map_err(|_| INVALID)?;
        let len = u32::try_from(plain.len() - 4).map_err(|_| INVALID)?;
        plain[..4].copy_from_slice(&len.to_be_bytes());
        plain.extend_from_slice(recovery);
        plain.extend_from_slice(receipt);
        plain.extend_from_slice(attachments);
        let sealed = seal(&self.key, self.binding.as_bytes(), &plain).map_err(|_| INVALID)?;
        if sealed.len() > LIMIT {
            return Err("snapshot retry plan exceeds its size limit".into());
        }
        disk::write_private(&self.path, &sealed)
            .map_err(|_| "cannot persist the snapshot retry plan".into())
    }

    pub(super) fn is_pending(&self) -> bool {
        self.path.try_exists().unwrap_or(true)
    }

    pub(super) fn clear(&self) {
        if disk::remove_private(&self.path).is_err() {
            tracing::warn!(target: "lastdbd::log_sync", "could not retire the completed snapshot retry plan");
        }
    }
}

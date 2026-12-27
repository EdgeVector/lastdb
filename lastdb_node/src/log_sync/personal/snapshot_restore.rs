//! Install the newest snapshot of a database into a new home.
//!
//! Check the owner's signed snapshot stream and creation citation, then verify the
//! manifest and each download by digest and length. Version 1 installs both native
//! stores. Version 2 installs the record store and rebuilds the file store from
//! authenticated references. The caller publishes the staged home by one rename.
//!
//! After the store opens on the installed files, [`adopt`] gives it its own
//! author stream and checks that its head rows are exactly the positions the
//! entry names. The first entry read on each stream after that must chain to the
//! hash held in the head row, which the ordinary check of an incoming entry does.

use std::path::Path;
use std::time::Instant;

use app_identity_crypto::SigningKey;
use fold_db::storage::disk_backup::accepted::OwnStream;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use mutation_log::{DatabaseId, NodeKey, SnapshotThrough};

use super::snapshot_entry::{read_verified_head, SnapshotStream, VerifiedSnapshot};
use super::snapshot_known::{self as known, Taken};
use super::snapshot_manifest::{self as manifest, Manifest, MANIFEST_LIMIT};
use super::Ctx;
use super::{attachment_index, attachment_restore, member_creation};
use crate::host::cloud_sync::SnapshotState;
use crate::log_sync::device;
use crate::log_sync::relay::RelayClient;

/// Files of a snapshot fetched at once. A small database is many small files, and one after
/// another each costs the round trips of its two requests.
const FILES_AT_ONCE: usize = 16;

/// A snapshot whose files are installed in a home that has no store open yet.
#[derive(Clone)]
pub struct SnapshotBase {
    /// The sequence number of the `snapshot` entry on the snapshot stream.
    pub seq: u64,
    /// Files installed.
    pub files: usize,
    /// Total length of the files.
    pub bytes: u64,
    /// Milliseconds spent fetching and installing the files.
    pub download_ms: u64,
    pub(super) owner: NodeKey,
    /// The hash of the creation that the snapshot was verified and installed under.
    pub(super) creation_entry_id: String,
    pub(super) through: Vec<SnapshotThrough>,
    /// When the snapshot entry was signed, the digest of its manifest, and the relay it came from.
    pub(super) taken_at_ms: u64,
    pub(super) manifest_blob_id: String,
    pub(super) relay: String,
}

impl SnapshotBase {
    /// The hash (hex) of the creation this snapshot was verified under.
    pub(super) fn creation_entry_id(&self) -> &str {
        &self.creation_entry_id
    }

    /// The number of streams the snapshot covers.
    #[must_use]
    pub fn streams(&self) -> usize {
        self.through.len()
    }

    /// The sequence number the snapshot holds the stream `name` through
    /// (`<node key hex>:<device id hex>`). `None` when it holds no entry of it.
    pub(super) fn through_of(&self, name: &str) -> Option<u64> {
        self.through.iter().find_map(|position| {
            let stream = position.stream_id(self.owner);
            let held = format!("{}:{}", stream.signer.to_hex(), stream.stream.to_hex());
            (held == name).then_some(position.seq)
        })
    }
}

/// Install the newest owned snapshot into an unopened store. The caller compares the
/// verified [`SnapshotBase::creation_entry_id`] with its local creation. No creation
/// or snapshot on the relay means `None` and no writes.
pub(super) async fn install_newest_snapshot(
    home: &Path,
    seed: &[u8; 32],
    relay_url: &str,
    database_id: &str,
    inventory: Option<&mut super::recovery_inventory::Inventory>,
) -> Result<Option<SnapshotBase>, String> {
    let signing_key = SigningKey::from_bytes(seed);
    let node_hex = NodeKey::from_bytes(signing_key.verifying_key().to_bytes()).to_hex();
    let database = DatabaseId::from_hex(database_id).map_err(|_| "database id is not hex")?;
    let stream = device::device_id(home)?;
    let client = RelayClient::new(relay_url, signing_key, node_hex.clone(), &stream)?;
    let streams = match client.streams(database_id, &node_hex).await {
        Err(error) if super::is_unborn_403(&error) => return Ok(None),
        result => result?,
    };
    // The creation stream holds only the creation, so a stream with more entries is not asked for it.
    let only_one: Vec<bool> = streams.iter().map(|stream| stream.head_seq != 1).collect();
    let Some((_, creation)) =
        member_creation::fetch(&client, database_id, &node_hex, &streams, &only_one).await?
    else {
        return Ok(None);
    };
    let snapshot_device = mutation_log::SNAPSHOT_STREAM;
    let snapshot_device_hex = snapshot_device.to_hex();
    let content_key = crate::host::owned::content_encryption_key(seed, database_id)?;
    let stream = SnapshotStream {
        database_id,
        database,
        content_key: &content_key,
        node_hex: &node_hex,
        signer: creation.header().signer,
        device: snapshot_device,
        device_hex: &snapshot_device_hex,
        creation_entry_id: creation.id(),
    };
    let data = crate::host::owned::Tables::data_dir(home, database_id);
    install_with_inventory(
        &data,
        &stream,
        &client,
        &streams,
        inventory.map(|out| (seed, out)),
    )
    .await
}

/// Install a verified database snapshot into a fresh directory. The caller selects
/// the store destination, relay credentials, owner, creation and snapshot stream.
pub(super) async fn install_database_snapshot(
    data: &Path,
    stream: &SnapshotStream<'_>,
    client: &RelayClient,
    streams: &[crate::log_sync::relay::StreamHead],
) -> Result<Option<SnapshotBase>, String> {
    install_with_inventory(data, stream, client, streams, None).await
}

async fn install_with_inventory(
    data: &Path,
    stream: &SnapshotStream<'_>,
    client: &RelayClient,
    streams: &[crate::log_sync::relay::StreamHead],
    inventory: Option<(&[u8; 32], &mut super::recovery_inventory::Inventory)>,
) -> Result<Option<SnapshotBase>, String> {
    // The relay keeps one snapshot: the newest. There is no older one to fall back to.
    let Some(verified) = read_verified_head(stream, client, streams).await? else {
        return Ok(None);
    };
    install_verified(data, stream, client, verified, inventory)
        .await
        .map(Some)
}

/// Fetch exactly the snapshot whose signed positions were checked by the caller.
pub(super) async fn install_verified(
    data: &Path,
    stream: &SnapshotStream<'_>,
    client: &RelayClient,
    verified: VerifiedSnapshot,
    inventory: Option<(&[u8; 32], &mut super::recovery_inventory::Inventory)>,
) -> Result<SnapshotBase, String> {
    let started = Instant::now();
    let manifest_blob_id = verified.body.manifest_blob_id.to_hex();
    let list = fetch_manifest(
        client,
        stream.database_id,
        &manifest_blob_id,
        verified.body.manifest_bytes,
    )
    .await?;
    if let Some((seed, out)) = inventory {
        *out = super::recovery_inventory::discover(client, stream.database_id, seed, &list).await?;
    }
    // A snapshot that does not fit is refused before anything is written.
    // The folder of the store does not exist yet: the nearest folder that does is on the same disk.
    let free = data
        .ancestors()
        .find(|folder| folder.exists())
        .and_then(|folder| rustix::fs::statvfs(folder).ok())
        .map(|vfs| vfs.f_bavail.saturating_mul(vfs.f_frsize));
    let (files, bytes) = attachment_restore::installed_size(client, &list);
    if free.is_some_and(|free| free < bytes) {
        return Err(format!(
            "not enough free disk space for the snapshot of this database: it holds {bytes} bytes"
        ));
    }
    // Reserve the destination before installing files. Cleanup is confined to a directory
    // created by this attempt, even when another restore selected the same destination.
    manifest::reserve_destination(data)
        .map_err(|error| format!("reserve snapshot destination: {error}"))?;
    if let Err(error) = install_files(client, stream, data, &list).await {
        let _ = manifest::remove_tree(data);
        return Err(error);
    }
    Ok(SnapshotBase {
        seq: verified.head.seq,
        files,
        bytes,
        download_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        owner: stream.signer,
        creation_entry_id: stream.creation_entry_id.to_hex(),
        through: verified.body.through,
        taken_at_ms: verified.time,
        manifest_blob_id,
        relay: client.base.clone(),
    })
}

/// Fetch the manifest `sha256` of `bytes` bytes from the relay in memory and check its files.
pub(super) async fn fetch_manifest(
    client: &RelayClient,
    database_id: &str,
    blob_id: &str,
    bytes: u64,
) -> Result<Manifest, String> {
    if bytes == 0 || bytes > MANIFEST_LIMIT {
        return Err("the snapshot entry names a manifest of an unusable length".into());
    }
    let raw = client.blob_get_bytes(database_id, blob_id, bytes).await?;
    let list = Manifest::read_stored(&raw).map_err(|_| "the manifest is invalid")?;
    manifest::validate_native(&list)?;
    Ok(list)
}

/// Check the snapshot layout before any download. The `layout` entry of this build's layout has
/// the digest of its bytes; another entry is fetched in memory (it is a few bytes) and read: a
/// later layout needs a newer LastDB, and bytes that are not a layout marker are damage.
async fn check_layout(
    client: &RelayClient,
    database_id: &str,
    list: &Manifest,
) -> Result<(), String> {
    use sha2::{Digest, Sha256};
    const MAX_LAYOUT_BYTES: u64 = 128;
    let entry = list
        .files
        .iter()
        .find(|file| file.path == disk_format::layout::LAYOUT_FILE)
        .ok_or("the snapshot names no layout")?;
    let ours = app_identity_crypto::hex_lower(&Sha256::digest(disk_format::versions::LAYOUT_BYTES));
    if entry.blob_id == ours {
        return Ok(());
    }
    if entry.bytes > MAX_LAYOUT_BYTES {
        return Err("the layout marker of the snapshot is damaged".into());
    }
    let bytes = client
        .blob_get_bytes(database_id, &entry.blob_id, entry.bytes)
        .await?;
    match disk_format::snapshot::read_layout(&bytes) {
        disk_format::snapshot::Layout::Known => Ok(()),
        disk_format::snapshot::Layout::Other(number) => Err(format!(
            "the snapshot is of layout {number}; it needs a newer LastDB"
        )),
        disk_format::snapshot::Layout::Damaged => {
            Err("the layout marker of the snapshot is damaged".into())
        }
    }
}

/// Fetch the native files of the snapshot into `data`, [`FILES_AT_ONCE`] at a time. After a
/// failure no other file starts, and the ones on the way end before this returns: the caller
/// removes `data`, and nothing may write there any more.
async fn fetch_native(
    client: &RelayClient,
    database_id: &str,
    data: &Path,
    list: &Manifest,
) -> Result<(), String> {
    // Listed before the loop, so that no closure is held across an await: see
    // `RelayClient::open_page`.
    let native: Vec<_> = list
        .files
        .iter()
        .filter(|file| manifest::is_native(&file.path))
        .collect();
    let mut waiting = native.into_iter();
    let mut running = FuturesUnordered::new();
    let mut fetched = Ok(());
    loop {
        while fetched.is_ok() && running.len() < FILES_AT_ONCE {
            let Some(file) = waiting.next() else { break };
            running.push(
                async move {
                    let dest = data.join(&file.path);
                    client
                        .blob_get(database_id, &file.blob_id, file.bytes, &dest)
                        .await
                }
                .boxed(),
            );
        }
        match running.next().await {
            Some(result) => fetched = fetched.and(result),
            None => return fetched,
        }
    }
}

/// Install native files and, for version 2, rebuild the file store before syncing it.
async fn install_files(
    client: &RelayClient,
    stream: &SnapshotStream<'_>,
    data: &Path,
    list: &Manifest,
) -> Result<(), String> {
    let db = stream.database_id;
    check_layout(client, db, list).await?;
    let rebuild = list.version == attachment_index::VERSION;
    if rebuild {
        manifest::create_record_layout(data)
    } else {
        manifest::create_layout(data)
    }
    .map_err(|error| error.to_string())?;
    // validate_native already refused a native file store in a version 2 manifest.
    fetch_native(client, db, data, list).await?;
    if rebuild {
        attachment_restore::restore(client, stream, data, list).await?;
    }
    attachment_restore::protect(data, stream.content_key).await?;
    manifest::sync_layout(data).map_err(|error| error.to_string())
}

/// Give the restored store its own author stream and check that it holds exactly
/// the stream positions that the snapshot entry names. `own` is the stream this device signed
/// in the store that the snapshot replaced: the restored store signs on from it and holds its
/// unsent entries again. A new device has none.
pub(super) async fn adopt(
    ctx: &Ctx<'_>,
    base: &SnapshotBase,
    own: Option<OwnStream>,
) -> Result<(), String> {
    let own_order = own.as_ref().map_or(0, |stream| stream.head.time);
    ctx.runtime
        .adopt_restored_snapshot(own)
        .await
        .map_err(|error| {
            format!("the restored store cannot start its own author stream: {error}")
        })?;
    let names: Vec<String> = base
        .through
        .iter()
        .map(|position| {
            let stream = position.stream_id(base.owner);
            format!("{}:{}", stream.signer.to_hex(), stream.stream.to_hex())
        })
        .collect();
    let heads = ctx
        .store
        .mutation_manager()
        .replay_stream_heads(&names)
        .await
        .map_err(|error| format!("the stream heads could not be read: {error}"))?;
    for (position, head) in base.through.iter().zip(heads) {
        let same = head.is_some_and(|held| {
            held.seq == position.seq
                && held.hash == position.entry_id.to_hex()
                && held.time_ms == position.time
        });
        if !same {
            return Err(
                "the installed snapshot does not hold the stream positions its entry names".into(),
            );
        }
    }
    let (floor_ms, ceiling_ms) = restored_clock_floor(ctx, base, own_order).await?;
    ctx.store
        .mutation_manager()
        .seed_restored_author_clock(floor_ms, ceiling_ms)
        .await
        .map_err(|error| format!("the restored store author clock could not be seeded: {error}"))?;
    ctx.store
        .schema_manager()
        .recover_blocked_schemas()
        .await
        .map_err(|error| {
            format!("the restored store could not recover an interrupted schema drop: {error}")
        })?;
    known::record(
        ctx,
        &Taken {
            state: SnapshotState::Installed,
            relay_base: &base.relay,
            taken_at_ms: base.taken_at_ms,
            files: base.files,
            bytes: base.bytes,
            manifest_blob_id: &base.manifest_blob_id,
            seq: base.seq,
            through: &base.through,
            device: ctx.identity.stream,
        },
    );
    Ok(())
}

/// Floor (and optional `LOCAL_AUTHOR_KEY` ceiling) for seeding a restored node's author clock.
/// On a non-owner member node, every remote timestamp (including owner positions, grants, creation,
/// and the snapshot's persisted local floor) is clamped below the member's pre-spool skew ceiling
/// so an owner with a fast clock cannot push the member past the relay's 5-minute `entries.time`
/// guard. On an owner node, owner timestamps are taken as-is and member positions are clamped to
/// wall clock + 5 minutes.
async fn restored_clock_floor(
    ctx: &Ctx<'_>,
    base: &SnapshotBase,
    own_order: u64,
) -> Result<(u64, Option<u64>), String> {
    let is_owner = ctx.may(mutation_log::Operation::DepositSegment);
    let member_ceiling = (!is_owner).then(super::apply::local_member_replay_ceiling);
    let clamp_remote = |order: u64, owner_signed: bool| match member_ceiling {
        Some(ceiling) => order.min(ceiling),
        None if owner_signed => order,
        None => super::apply::clamp_member_order(order),
    };
    let through_floor = base
        .through
        .iter()
        .map(|position| clamp_remote(position.time, position.owner_stream().is_some()))
        .max()
        .unwrap_or(0);
    let grant_floor = super::cited::grant_book(&ctx.store)
        .await?
        .grants()
        .map(|grant| clamp_remote(grant.position.time, true))
        .max()
        .unwrap_or(0);
    let creation_floor = clamp_remote(ctx.creation_entry.header().time_ms, true);
    Ok((
        through_floor
            .max(grant_floor)
            .max(creation_floor)
            .max(own_order),
        member_ceiling,
    ))
}

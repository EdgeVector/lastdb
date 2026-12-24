//! The uploads of a snapshot: the creation, the files the relay lacks, the manifest, and the checks
//! around the snapshot entry.

use std::collections::BTreeMap;
use std::io::Seek;
use std::path::Path;
use std::time::Instant;

use fold_db::storage::disk_pack::snapshot::DatabaseSnapshot;
use sha2::{Digest, Sha256};

use super::snapshot_entry::snapshot_head;
use super::snapshot_manifest::{FileEntry, Manifest};
use super::snapshot_pending::Prepared;
use super::snapshot_state::Last;
use super::Ctx;
use crate::host::cloud_sync::SnapshotState;
use crate::log_sync::blob_transfer::SIZE_REFUSED;
use crate::log_sync::relay::{RelayClient, StreamHead as RelayStream};

/// Starts the error of a snapshot that cannot be published until the relay takes larger files.
pub(super) const TOO_LARGE: &str = "snapshot cannot be published";

/// Outcome of verifying a locally unchanged snapshot against the relay's live head and blobs.
pub(super) enum UnchangedCheck {
    /// Relay head and `blob.list` confirm the manifest and every file in `last`.
    Verified,
    /// Relay lacks the snapshot head or one of its blobs; reuse any `blob.list` map already read.
    NeedsPublish(Option<BTreeMap<String, u64>>),
}

/// Confirm on the relay that `last` is still the head of the snapshot stream and every blob it
/// names (manifest and files) is stored at its expected byte length.
pub(super) async fn check_unchanged(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
    last: &Last,
) -> Result<UnchangedCheck, String> {
    let Some((head, body)) = snapshot_head(ctx, client, streams).await? else {
        return Ok(UnchangedCheck::NeedsPublish(None));
    };
    let raw = serde_json::to_vec(&last.manifest).map_err(|_| "cannot encode the manifest")?;
    let blob_id = app_identity_crypto::hex_lower(&Sha256::digest(&raw));
    let len = raw.len() as u64;
    let head_matches = head.seq == last.report.seq
        && body.manifest_blob_id.to_hex() == blob_id
        && body.manifest_bytes == len
        && body.through == last.through;
    if !head_matches {
        return Ok(UnchangedCheck::NeedsPublish(None));
    }
    let held = client.blob_list(&ctx.database_id).await?;
    let complete = held.get(&blob_id) == Some(&len)
        && last
            .manifest
            .files
            .iter()
            .all(|file| held.get(&file.blob_id) == Some(&file.bytes));
    if complete {
        Ok(UnchangedCheck::Verified)
    } else {
        Ok(UnchangedCheck::NeedsPublish(Some(held)))
    }
}

/// True when `log/append` definitively refused the entry without storing it.
pub(super) fn definitive_append_rejection(error: &str) -> bool {
    error.contains("HTTP 400")
        || error.contains("HTTP 403")
        || error.contains("HTTP 409")
        || (error.contains("HTTP 429") && error.contains("quota.bytes"))
}

/// The relay takes a blob only for a database whose creation it holds.
pub(super) async fn ensure_creation(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    streams: &[RelayStream],
) -> Result<(), String> {
    if streams
        .iter()
        .any(|stream| stream.is(&ctx.owner_hex, &ctx.creation_device_hex))
    {
        return Ok(());
    }
    let (stored, duplicate) = client
        .append(&ctx.database_id, std::slice::from_ref(&ctx.creation_entry))
        .await?;
    if stored + duplicate == 1 {
        super::account::label(ctx, client).await;
        Ok(())
    } else {
        Err("the relay did not take the creation entry".into())
    }
}

/// Options controlling how a snapshot cut is uploaded and named.
pub(super) struct UploadOpts<'a> {
    pub(super) first: bool,
    pub(super) cached_held: Option<&'a BTreeMap<String, u64>>,
    pub(super) existing_snap_seq: u64,
    pub(super) prepared: &'a Prepared,
    pub(super) streams: &'a [RelayStream],
}

/// Upload and verify the files before naming the snapshot, then recheck for older relays.
pub(super) async fn upload_and_name(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cut: &DatabaseSnapshot,
    through: &[mutation_log::SnapshotThrough],
    opts: UploadOpts<'_>,
) -> Result<(mutation_log::StreamHead, String, usize, u64), String> {
    let list = &opts.prepared.list;
    // A proof build names a later layout marker when the proof asks (`log_sync::proof_future`).
    #[cfg(feature = "proof-future-label")]
    let later = crate::log_sync::proof_future::later_layout(ctx.host, &ctx.database_id)
        .map(|bytes| with_layout(list, &bytes));
    #[cfg(feature = "proof-future-label")]
    let list = later.as_ref().unwrap_or(list);
    let ((uploaded_files, uploaded_bytes), (blob_id, length)) =
        stage_cut_blobs(ctx, client, cut, list, &opts).await?;
    let named = Named {
        list,
        blob_id: &blob_id,
        bytes: length,
        opts: &opts,
    };
    let (before_files, before_bytes) = verify_named(ctx, client, cut, &named).await?;
    super::snapshot_staging::mark_before_append(
        ctx,
        client,
        opts.streams,
        opts.existing_snap_seq,
        list,
    )
    .await?;
    let head = super::snapshot_entry::append_snapshot(
        ctx,
        client,
        opts.first,
        (blob_id.as_str(), length),
        opts.existing_snap_seq,
        through,
    )
    .await?;
    let (again_files, again_bytes) = verify_named(ctx, client, cut, &named).await?;
    Ok((
        head,
        blob_id,
        uploaded_files + before_files + again_files,
        uploaded_bytes + before_bytes + again_bytes,
    ))
}

/// Upload missing files of `cut` and `list` to the relay. Unnamed uploads are
/// ineligible for cleanup until a signed snapshot replaces them.
async fn stage_cut_blobs(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cut: &DatabaseSnapshot,
    list: &Manifest,
    opts: &UploadOpts<'_>,
) -> Result<((usize, u64), (String, u64)), String> {
    let fetched;
    let held = if let Some(held) = opts.cached_held {
        held
    } else {
        fetched = client.blob_list(&ctx.database_id).await?;
        &fetched
    };
    let uploaded = upload_files(ctx, client, cut, &list.files, held, opts).await?;
    let manifest = put_manifest(ctx, client, list, held).await?;
    Ok((uploaded, manifest))
}

/// Upload the manifest as a blob. Returns its digest and length.
async fn put_manifest(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    list: &Manifest,
    held: &BTreeMap<String, u64>,
) -> Result<(String, u64), String> {
    let bytes = list.upload_bytes()?;
    let blob_id = app_identity_crypto::hex_lower(&Sha256::digest(&bytes));
    let len = bytes.len() as u64;
    if held.get(&blob_id) == Some(&len) {
        client
            .snapshot_object(&ctx.database_id, &blob_id, len)
            .await?
            .ok_or("the relay lists the pending manifest but its bytes are missing")?;
        return Ok((blob_id, len));
    }
    client
        .put_snapshot_bytes(&ctx.database_id, &blob_id, &bytes)
        .await?;
    Ok((blob_id, len))
}

/// Upload each file of the cut that the relay does not hold with that digest and length, as a
/// blob named by its digest. `held` is what `blob.list` answered: the relay, not a record of
/// this device, says what is there. Returns how many files and bytes went up.
async fn upload_files(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cut: &DatabaseSnapshot,
    files: &[FileEntry],
    held: &BTreeMap<String, u64>,
    opts: &UploadOpts<'_>,
) -> Result<(usize, u64), String> {
    let mut todo: Vec<&FileEntry> = files
        .iter()
        .filter(|entry| held.get(&entry.blob_id) != Some(&entry.bytes))
        .collect();
    // Upload largest files first so a relay SIZE_REFUSED fails before smaller blobs are committed.
    todo.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.path.cmp(&b.path)));
    let total_bytes: u64 = todo.iter().map(|entry| entry.bytes).sum();
    let (mut uploaded_files, mut uploaded_bytes) = (0, 0);
    let progress = |files: usize, bytes: u64| {
        super::snapshot_known::mark(
            ctx,
            SnapshotState::InProgress,
            Some(format!(
                "uploaded {files} of {} files, {bytes} of {total_bytes} bytes",
                todo.len()
            )),
        );
    };
    progress(0, 0);
    for entry in &todo {
        put_file(ctx, client, cut, entry, opts).await?;
        uploaded_files += 1;
        uploaded_bytes += entry.bytes;
        progress(uploaded_files, uploaded_bytes);
    }
    Ok((uploaded_files, uploaded_bytes))
}

/// Proof builds only: `list` with its `layout` entry naming `bytes`.
#[cfg(feature = "proof-future-label")]
fn with_layout(list: &Manifest, bytes: &[u8]) -> Manifest {
    let mut list = list.clone();
    for file in &mut list.files {
        if file.path == disk_format::layout::LAYOUT_FILE {
            file.blob_id = app_identity_crypto::hex_lower(&Sha256::digest(bytes));
            file.bytes = bytes.len() as u64;
        }
    }
    list
}

/// Put one file of the cut on the relay.
async fn put_file(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cut: &DatabaseSnapshot,
    entry: &FileEntry,
    opts: &UploadOpts<'_>,
) -> Result<(), String> {
    let prepared = opts.prepared;
    let auxiliary = match entry.path.as_str() {
        super::attachment_index::PATH => Some(&prepared.attachments.bytes),
        super::recovery_inventory::PATH => Some(&prepared.recovery),
        super::snapshot_receipt::PATH => Some(&prepared.receipt),
        _ => None,
    };
    if let Some(bytes) = auxiliary {
        return client
            .put_snapshot_bytes(&ctx.database_id, &entry.blob_id, bytes)
            .await;
    }
    if entry.path.starts_with(super::attachment_index::PREFIX) {
        return Err(
            "a referenced attachment disappeared, retry the snapshot before cleanup".into(),
        );
    }
    #[cfg(feature = "proof-future-label")]
    if entry.path == disk_format::layout::LAYOUT_FILE {
        if let Some(bytes) = crate::log_sync::proof_future::later_layout(ctx.host, &ctx.database_id)
        {
            return client
                .put_snapshot_bytes(&ctx.database_id, &entry.blob_id, &bytes)
                .await;
        }
    }
    let mut file = cut
        .open_file(Path::new(&entry.path))
        .map_err(|error| error.to_string())?;
    file.rewind().map_err(|error| error.to_string())?;
    client
        .put_snapshot_file(
            &ctx.database_id,
            &entry.blob_id,
            tokio::fs::File::from_std(file),
        )
        .await
        .map_err(|error| {
            if error.starts_with(SIZE_REFUSED) {
                too_large(client, entry, opts.first)
            } else {
                error
            }
        })
}

/// The manifest to be named, with its digest and length.
struct Named<'a> {
    list: &'a Manifest,
    blob_id: &'a str,
    bytes: u64,
    opts: &'a UploadOpts<'a>,
}

/// Check the manifest and its files on the relay, restoring missing blobs from the pinned cut.
/// The check also runs after append for older relays. Returns the file uploads made by this call.
async fn verify_named(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    cut: &DatabaseSnapshot,
    named: &Named<'_>,
) -> Result<(usize, u64), String> {
    let held = client.blob_list(&ctx.database_id).await?;
    let (mut files, mut bytes) = (0, 0);
    for entry in &named.list.files {
        if held.get(&entry.blob_id) == Some(&entry.bytes) {
            continue;
        }
        put_file(ctx, client, cut, entry, named.opts).await?;
        files += 1;
        bytes += entry.bytes;
    }
    let manifest_missing = held.get(named.blob_id) != Some(&named.bytes);
    if manifest_missing {
        let (blob_id, length) = put_manifest(ctx, client, named.list, &held).await?;
        if blob_id != named.blob_id || length != named.bytes {
            return Err("the snapshot manifest changed during upload".into());
        }
    }
    if files > 0 || manifest_missing {
        let held = client.blob_list(&ctx.database_id).await?;
        if held.get(named.blob_id) != Some(&named.bytes)
            || named
                .list
                .files
                .iter()
                .any(|file| held.get(&file.blob_id) != Some(&file.bytes))
        {
            return Err("the relay does not list every committed snapshot blob".into());
        }
    }
    if files > 0 {
        tracing::info!(target: "lastdbd::log_sync", files, "snapshot files that a sweep dropped were uploaded again");
    }
    Ok((files, bytes))
}

pub(super) fn elapsed_ms(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// The error of a snapshot whose file the relay refused for its size. It names the run file by
/// its name only, never its content or its path, and says what a person can do.
fn too_large(client: &RelayClient, entry: &FileEntry, first: bool) -> String {
    let name = Path::new(&entry.path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("a data file");
    let detail = if first {
        "Cloud sync waits for this first snapshot before uploading entries. \
         Reduce the stored data and run `lastdb cloud snapshot` (or wait for the automatic retry) \
         to re-cut the initial snapshot, or publish once the relay's limit is raised."
    } else {
        "Writes and entries are not affected. \
         The snapshot can be published when the relay's limit is raised or this node can send large files in parts."
    };
    format!(
        "{TOO_LARGE}: the file {name} is {} bytes ({} MiB), and the relay at {} refuses a file that large. \
         The limit of that relay on one file is smaller. {detail}",
        entry.bytes,
        entry.bytes >> 20,
        super::snapshot_known::origin(&client.base),
    )
}

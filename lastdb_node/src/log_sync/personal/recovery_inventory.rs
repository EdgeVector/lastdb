//! Owner-only recovery index in the signed personal snapshot. The ordinary manifest
//! retains this blob during sweeps. Older readers skip this non-store path (S4).
//! No grant, link, key, or joined database belongs in the index.
use std::collections::BTreeMap;

use app_identity_crypto::SigningKey;
use fold_db::crypto::unified::{open_to_key, seal_to_key};
use mutation_log::DatabaseId;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::snapshot_known as known;
use super::snapshot_manifest::{FileEntry, Manifest};
use super::snapshot_restore::fetch_manifest;
use super::Ctx;
use crate::host::owned::ReadKey;
use crate::log_sync::relay::RelayClient;

pub(super) const PATH: &str = "recovery/owned-v1";
const LIMIT: u64 = 1024 * 1024;
pub(super) type Inventory = BTreeMap<String, String>;

fn binding(default: &str) -> String {
    format!("{PATH}/{default}")
}

// Only after the caller verified the owner's signature and manifest digest.
async fn read(
    client: &RelayClient,
    default: &str,
    key: &SigningKey,
    list: &Manifest,
) -> Result<(Inventory, Vec<u8>), String> {
    if list
        .files
        .iter()
        .any(|f| f.path.starts_with("recovery/owned-") && f.path != PATH)
    {
        return Err("the recovery inventory needs a newer LastDB".into());
    }
    let Some(entry) = list.files.iter().find(|f| f.path == PATH) else {
        return Ok((Inventory::new(), Vec::new()));
    };
    if entry.bytes > LIMIT {
        return Err("the recovery inventory exceeds the size limit".into());
    }
    let bytes = client
        .blob_get_bytes(default, &entry.blob_id, entry.bytes)
        .await?;
    let plain = Zeroizing::new(
        open_to_key(key, binding(default).as_bytes(), &bytes)
            .map_err(|_| "cannot open the signed recovery inventory")?,
    );
    let rows: Inventory =
        serde_json::from_slice(&plain).map_err(|_| "invalid recovery inventory")?;
    for (id, name) in &rows {
        if id == default
            || DatabaseId::from_hex(id).is_err()
            || !crate::profile::valid_database_name(name)
        {
            return Err("invalid database in the recovery inventory".into());
        }
    }
    Ok((rows, bytes))
}

// A name is local to a device. Keep all IDs even when names collide across
// devices. Reserve every ID so a fallback cannot shadow a different selector.
pub(super) fn disambiguate(rows: &mut Inventory, default: &str) {
    let mut used = std::collections::BTreeSet::from([default.to_owned()]);
    used.extend(rows.keys().cloned());
    for (id, name) in rows {
        if !used.insert(name.clone()) {
            name.clone_from(id);
        }
    }
}

// A matching local copy lets an unchanged snapshot repair a missing manifest
// on the relay. Trust only the exact length and SHA-256 in the verified entry.
pub(super) async fn previous_manifest(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    head: &mutation_log::SnapshotBody,
    pending: Option<&super::snapshot_pending::Plan>,
) -> Result<Manifest, String> {
    let digest = head.manifest_blob_id.to_hex();
    if let Some(plan) = pending {
        let raw = plan.list.upload_bytes()?;
        if raw.len() as u64 == head.manifest_bytes
            && app_identity_crypto::hex_lower(&Sha256::digest(&raw)) == digest
        {
            return Ok(plan.list.clone());
        }
    }
    if let Some(last) = super::snapshot_state::load_last(&ctx.host.home, &ctx.database_id)? {
        let raw = last.manifest.upload_bytes()?;
        if raw.len() as u64 == head.manifest_bytes
            && app_identity_crypto::hex_lower(&Sha256::digest(&raw)) == digest
        {
            super::snapshot_manifest::validate_native(&last.manifest)?;
            return Ok(last.manifest);
        }
    }
    fetch_manifest(client, &ctx.database_id, &digest, head.manifest_bytes).await
}

pub(super) async fn discover(
    client: &RelayClient,
    default: &str,
    seed: &[u8; 32],
    list: &Manifest,
) -> Result<Inventory, String> {
    let (mut rows, _) =
        read_or_rebuild(client, default, &SigningKey::from_bytes(seed), list).await?;
    disambiguate(&mut rows, default);
    Ok(rows)
}

// Repair only the known supplementary inventory. Never discard a newer format
// or interpret an outage on a legacy service as an empty directory.
async fn read_or_rebuild(
    client: &RelayClient,
    default: &str,
    key: &SigningKey,
    list: &Manifest,
) -> Result<(Inventory, Vec<u8>), String> {
    match read(client, default, key, list).await {
        Err(error)
            if !list
                .files
                .iter()
                .any(|f| f.path.starts_with("recovery/owned-") && f.path != PATH) =>
        {
            let seed = Zeroizing::new(key.to_bytes());
            let rows = super::account::discover(&client.base, &seed)
                .await?
                .filter(|listed| listed.personal)
                .map(|listed| listed.siblings)
                .ok_or(error)?;
            Ok((rows, Vec::new()))
        }
        result => result,
    }
}

// Carry forward the last signed inventory even on a device with a partial registry.
// Reuse unchanged ciphertext so a repeated snapshot remains a no-op.
pub(super) async fn include(
    ctx: &Ctx<'_>,
    client: &RelayClient,
    previous: Option<&mutation_log::SnapshotBody>,
    files: &mut Vec<FileEntry>,
    pending: Option<&super::snapshot_pending::Plan>,
) -> Result<Vec<u8>, String> {
    let default = ctx.host.owned.default_id();
    if ctx.database_id != default {
        return Ok(Vec::new());
    }
    let key = &ctx.identity.signing_key;
    let (mut rows, mut bytes) = if let Some(head) = previous {
        let list = previous_manifest(ctx, client, head, pending).await?;
        read_or_rebuild(client, default, key, &list).await?
    } else {
        (Inventory::new(), Vec::new())
    };
    let before = rows.clone();
    let origin = known::origin(&client.base);
    for row in ctx.host.owned.rows() {
        if row.id == default || !matches!(row.read_key, ReadKey::Derived) {
            continue;
        }
        // A registry entry can precede its first upload. Never promise recovery
        // from a different relay, or for a local-only store.
        if known::known_checked(&ctx.host.home, &row.id)?.is_some_and(|s| {
            s.relay.as_deref() == Some(origin.as_str()) && s.seq.is_some_and(|seq| seq > 0)
        }) {
            rows.insert(row.id, row.name.ok_or("missing owned database name")?);
        }
    }
    // A signed local history or old manifest can outlive a cloud copy.
    // Keep legacy labels only for IDs still owned here. Keep the old
    // snapshot-only path when the relay predates account discovery.
    if !rows.is_empty() {
        let seed = Zeroizing::new(key.to_bytes());
        if let Some(directory) = super::account::discover(&client.base, &seed).await? {
            rows.retain(|id, _| directory.siblings.contains_key(id));
        }
    }
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    disambiguate(&mut rows, default);
    if bytes.is_empty() || rows != before {
        let plain = Zeroizing::new(
            serde_json::to_vec(&rows).map_err(|_| "cannot encode recovery inventory")?,
        );
        let bound = binding(default);
        let retry = pending.map(|p| p.recovery.as_slice()).unwrap_or_default();
        let same = if retry.is_empty() {
            false
        } else {
            let held = Zeroizing::new(
                open_to_key(key, bound.as_bytes(), retry)
                    .map_err(|_| "cannot open the pending recovery inventory")?,
            );
            held.as_slice() == plain.as_slice()
        };
        bytes = if same {
            retry.to_vec()
        } else {
            seal_to_key(&key.verifying_key().to_bytes(), bound.as_bytes(), &plain)
                .map_err(|_| "cannot seal recovery inventory")?
        };
    }
    if bytes.len() as u64 > LIMIT || files.len() >= relay_protocol::MAX_MANIFEST_FILES {
        return Err("the recovery inventory does not fit the snapshot".into());
    }
    files.push(FileEntry {
        path: PATH.to_owned(),
        bytes: bytes.len() as u64,
        blob_id: app_identity_crypto::hex_lower(&Sha256::digest(&bytes)),
    });
    files.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(bytes)
}

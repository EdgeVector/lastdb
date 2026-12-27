//! Enroll an accepted direct-R2 share: stage the owner's latest snapshot, then open.

use app_identity_crypto::{SigningKey, VerifyingKey};
use cloud_log_storage::{
    open_object, verify_metadata, DirectSnapshotManifest, LatestSnapshot, ObjectKey, OwnedDatabase,
    StreamRegistry,
};
use fold_db::storage::disk_pack::LAYOUT_FILE;
use mutation_log::NodeKey;
use relay_protocol::MANIFEST_LIMIT;

use super::{
    lookup, paths, DevDriver, DevDriverConfig, DevSchedule, DirectRead, DirectWriter, OwnerProgress,
};
use crate::host::databases::Entry as DbEntry;
use crate::host::owned::ReadKey;
use crate::host::Host;
use crate::log_sync::personal::direct_snapshot::{files, SelectedSnapshot};
use crate::log_sync::waiting::Waited;
use crate::share_link::OpenedLink;

/// Open one waiting Given+locator database via the owner's direct-R2 snapshot.
///
/// # Errors
/// Surfaces transport and verification failures while leaving the row waiting.
pub(in crate::log_sync) async fn try_open(host: &Host, database_id: &str) -> Option<Waited> {
    let entry = host.databases.waiting_entry(database_id)?;
    let ReadKey::Given { link, .. } = host.owned.row_of(database_id)?.read_key else {
        return None;
    };
    let opened = match crate::share_link::open(&link) {
        Ok(opened) if opened.is_direct_r2() => opened,
        Ok(_) => {
            return Some(Waited::Failed(
                "direct R2 share link is missing an owner locator".into(),
            ))
        }
        Err(_) => return Some(Waited::Failed("direct R2 share link is invalid".into())),
    };
    match open_share(host, &entry, &opened).await {
        Ok(()) => Some(Waited::Open),
        Err(error) => {
            host.databases
                .still_waits(database_id, format!("waiting for direct R2: {error}"));
            Some(Waited::Waits)
        }
    }
}

/// Build a member driver for an already-open Given+locator database.
pub(super) async fn driver(
    host: &Host,
    relay: &str,
    id: &str,
    personal: &str,
    signing_key: &SigningKey,
) -> Result<DevDriver, String> {
    let row = host
        .owned
        .row_of(id)
        .ok_or("direct R2 shared database is not registered")?;
    let ReadKey::Given { link, .. } = row.read_key else {
        return Err("direct R2 member enroll requires a received share".into());
    };
    let opened = crate::share_link::open(&link).map_err(|_| "invalid direct R2 share link")?;
    let locator = opened
        .owner_locator()
        .ok_or("direct R2 share link is missing an owner locator")?
        .to_owned();
    let owner_verify = owner_verifying_key(&opened)?;
    paths::ensure_dir(&host.home, id, personal)?;
    let paths = paths::journals(&host.home, id, personal);
    if !paths.cursor_file.is_file() {
        return Err("direct R2 shared database has no progress journal".into());
    }
    let write = DirectWriter::for_owner_locator(relay, signing_key.clone(), locator)?;
    let mut driver = DevDriver::open(DevDriverConfig {
        database_id: id.to_owned(),
        read: DirectRead::new(&super::dev_read_origin()?)?,
        write,
        attachment_relay: relay.to_owned(),
        paths,
        schedule: DevSchedule::default(),
        signing_key: signing_key.clone(),
        content_key: *opened.content_key(),
        owner_verify: Some(owner_verify),
        shared: true,
    })?;
    super::member_driver::admit(host, &mut driver, &opened).await?;
    Ok(driver)
}

async fn open_share(host: &Host, entry: &DbEntry, opened: &OpenedLink) -> Result<(), String> {
    let id = entry.id.as_str();
    let locator = opened
        .owner_locator()
        .ok_or("direct R2 share link is missing an owner locator")?;
    let key = *opened.content_key();
    let owner = owner_verifying_key(opened)?;
    let personal = host.owned.default_id().to_owned();
    paths::ensure_dir(&host.home, id, &personal)?;
    let reader = DirectRead::new(&super::dev_read_origin()?)?;
    if !entry.folder.join(LAYOUT_FILE).exists() {
        let selected = select_share(&reader, locator, id, &key, &owner)
            .await?
            .ok_or("direct R2 shared database has no verified snapshot yet")?;
        let owned = OwnedDatabase {
            database_id: id.to_owned(),
            creation_id: selected.manifest.creation_id.clone(),
        };
        files::stage_with_key(&reader, locator, &key, &owned, &selected, &entry.folder).await?;
        OwnerProgress::from_manifest(&selected.manifest)?
            .persist(&paths::journals(&host.home, id, &personal).cursor_file)?;
    }
    finish_open(host, entry, opened).await
}

async fn finish_open(host: &Host, entry: &DbEntry, opened: &OpenedLink) -> Result<(), String> {
    let id = entry.id.as_str();
    host.databases.hold(id);
    let result = async {
        host.install(entry.clone()).await?;
        let database = host
            .databases
            .get(id)
            .ok_or("direct R2 shared database did not open")?;
        let creation = crate::log_sync::personal::cited::creation(&database.store)
            .await?
            .ok_or("direct R2 shared snapshot has no signed creation")?;
        let db = mutation_log::DatabaseId::from_hex(id).map_err(|_| "invalid database id")?;
        let verified = mutation_log::verify_creation(&db, &creation)
            .map_err(|_| "direct R2 shared creation is invalid")?;
        if verified.owner.to_hex() != opened.owner_hex() {
            return Err("direct R2 shared creation names another owner".into());
        }
        if let Some(author) = crate::database_author::of(&host.home, id) {
            author.bind_creation_entry(&creation)?;
        }
        Ok(())
    }
    .await;
    host.databases.release(id);
    result
}

async fn select_share(
    reader: &DirectRead,
    locator: &str,
    database_id: &str,
    key: &[u8; 32],
    owner: &VerifyingKey,
) -> Result<Option<SelectedSnapshot>, String> {
    let path = ObjectKey::latest(locator, database_id)?;
    let super::Fetch::Found(raw) = reader.get(&path, MANIFEST_LIMIT as usize).await? else {
        return Ok(None);
    };
    let latest: LatestSnapshot = lookup::latest(&raw.bytes, &path, key, owner)?;
    let max = usize::try_from(latest.manifest_bytes)
        .ok()
        .filter(|bytes| (*bytes as u64) <= MANIFEST_LIMIT)
        .ok_or("direct R2 latest names an oversized manifest")?;
    let path = ObjectKey::snapshot_manifest(
        locator,
        database_id,
        &latest.generation,
        &latest.manifest_id,
    )?;
    let super::Fetch::Found(data) = reader.get(&path, max).await? else {
        return Err("direct R2 latest names a missing manifest".into());
    };
    latest.verify_manifest_bytes(&data.bytes)?;
    let opened = open_object(&path, key, &data.bytes).map_err(|error| error.to_string())?;
    let manifest: DirectSnapshotManifest = verify_metadata(&path, owner, &opened)?;
    latest.verify_manifest_identity(&manifest)?;
    let streams = ObjectKey::streams(locator, database_id)?;
    let super::Fetch::Found(data) = reader.get(&streams, MANIFEST_LIMIT as usize).await? else {
        return Err("direct R2 snapshot has no signed stream registry".into());
    };
    let roster: StreamRegistry = lookup::roster(&data.bytes, &streams, key, owner)?;
    if roster.creation_id != manifest.creation_id
        || roster.generation != manifest.generation
        || roster.revision < manifest.roster_revision
        || !roster
            .streams
            .iter()
            .any(|stream| stream.signer == NodeKey::from_bytes(owner.to_bytes()).to_hex())
    {
        return Err("direct R2 snapshot and stream registry disagree".into());
    }
    Ok(Some(SelectedSnapshot {
        latest,
        manifest,
        roster,
        latest_etag: raw.etag,
    }))
}

fn owner_verifying_key(opened: &OpenedLink) -> Result<VerifyingKey, String> {
    let bytes = fold_db::hex::hex_decode_array::<32>(opened.owner_hex())
        .ok_or("direct R2 share owner is not hex")?;
    VerifyingKey::from_bytes(&bytes).map_err(|_| "direct R2 share owner key is invalid".into())
}

//! Admit and register an accepted share's writer stream for direct-R2 sync.

use std::path::Path;
use std::sync::Arc;

use app_identity_crypto::SigningKey;
use cloud_log_storage::RegisteredStream;
use fold_db::fold_db_core::FoldDB;
use mutation_log::DatabaseId;

use super::reader::Until;
use super::share::{is_given_direct_r2, DirectLink};
use super::{
    paths, public, DevDriver, DevDriverConfig, DevSchedule, DirectRead, DirectWriter, OwnerProgress,
};
use crate::host::Host;
use crate::log_sync::personal;
use crate::log_sync::relay::RelayClient;

/// Build a member driver for an already-open received database.
pub(super) async fn open(
    host: &Host,
    relay: &str,
    id: &str,
    personal: &str,
    signing_key: &SigningKey,
) -> Result<DevDriver, String> {
    let link = DirectLink::from_registry(host, id)?;
    paths::ensure_dir(&host.home, id, personal)?;
    let paths = paths::journals(&host.home, id, personal);
    if !paths.cursor_file.is_file() {
        return Err("direct R2 shared database has no progress journal".into());
    }
    let read = DirectRead::new(&super::read_origin()?)?;
    if personal::direct_change::has_kept(host, id)? {
        apply_kept(host, &link, &read, &paths.cursor_file).await?;
    }
    let mut driver = DevDriver::open(DevDriverConfig {
        database_id: id.to_owned(),
        read,
        write: DirectWriter::for_owner_locator(relay, signing_key.clone(), link.locator.clone())?,
        attachment_relay: relay.to_owned(),
        paths,
        schedule: DevSchedule::default(),
        signing_key: signing_key.clone(),
        content_key: *link.content_key,
        owner_verify: Some(link.owner),
        shared: true,
    })?;
    admit(host, &mut driver, &link).await?;
    Ok(driver)
}

/// Apply what this device wrote before a change from the relay log, once the entries of the
/// other writers are there. Nothing is sent before.
async fn apply_kept(
    host: &Host,
    link: &DirectLink,
    read: &DirectRead,
    journal: &Path,
) -> Result<(), String> {
    let id = link.database_id.as_str();
    let lock = personal::turn_lock(&host.home, id);
    let _turn = lock.lock().await;
    let database = host
        .databases
        .find(id)
        .ok_or("direct R2 shared database is not open")?
        .map_err(|_| "direct R2 shared database is not serving")?;
    let creation = personal::held_creation(host, &database)
        .await?
        .ok_or("direct R2 shared database has no signed creation")?;
    let ctx = personal::Ctx {
        host,
        target: Arc::new(personal::SyncDatabase::of(host, &database, creation)?),
    };
    let mut progress = OwnerProgress::load(journal)?;
    public::read_on(&ctx, link, read, &mut progress, journal, Until::End).await?;
    let client = RelayClient::for_host(host, &link.attachment_relay)?;
    personal::direct_change::apply_kept(&ctx, &client).await
}

/// Resume or announce this device's stream for a shared direct-R2 database.
async fn admit(host: &Host, driver: &mut DevDriver, link: &DirectLink) -> Result<(), String> {
    let id = driver.database_id().to_owned();
    let database = host
        .databases
        .find(&id)
        .ok_or("direct R2 shared database is not open")?
        .map_err(|_| "direct R2 shared database is not serving")?;
    if !host.databases.is_serving(&database) || !database.is_shared() {
        return Err("direct R2 member enroll requires an open shared database".into());
    }
    let creation = personal::held_creation(host, &database)
        .await?
        .ok_or("direct R2 shared database has no signed creation")?;
    let db = DatabaseId::from_hex(&id).map_err(|_| "invalid database id")?;
    let verified = mutation_log::verify_creation(&db, &creation)
        .map_err(|_| "direct R2 shared creation is invalid")?;
    if verified.owner != link.owner_node() {
        return Err("direct R2 shared creation names another owner".into());
    }
    register_if_granted(host, driver, &id, &database.store).await
}

/// After grants land on a reader-only shared driver, promote it to a registered writer.
///
/// # Errors
/// Surfaces store, grant, or registration failures.
pub(super) async fn promote(host: &Host, driver: &mut DevDriver) -> Result<bool, String> {
    if !driver.is_shared() || driver.has_writer() {
        return Ok(false);
    }
    let id = driver.database_id().to_owned();
    let database = host
        .databases
        .find(&id)
        .ok_or("direct R2 shared database is not open")?
        .map_err(|_| "direct R2 shared database is not serving")?;
    let (held, _) = personal::held(host, &id, &database.store).await?;
    if !held.write && !held.propose {
        return Ok(false);
    }
    if !is_given_direct_r2(host, &id) {
        return Ok(false);
    }
    let link = DirectLink::from_registry(host, &id)?;
    admit(host, driver, &link).await?;
    Ok(driver.has_writer())
}

async fn register_if_granted(
    host: &Host,
    driver: &mut DevDriver,
    id: &str,
    store: &FoldDB,
) -> Result<(), String> {
    let (held, _) = personal::held(host, id, store).await?;
    if !held.write && !held.propose {
        // Read-only members poll without registering a writer stream.
        return driver.admit_reader().await;
    }
    let author = crate::database_author::of(&host.home, id).ok_or("missing local author")?;
    let identity = author.identity();
    let writer = RegisteredStream {
        signer: identity.signer.to_hex(),
        stream: identity.stream.to_hex(),
        first_mutation_seq: 1,
    };
    driver.admit_writer(writer, true).await
}

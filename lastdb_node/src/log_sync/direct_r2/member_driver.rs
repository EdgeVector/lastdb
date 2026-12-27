//! Admit and register an accepted share's writer stream for direct-R2 sync.

use app_identity_crypto::SigningKey;
use cloud_log_storage::{BundleKind, RegisteredStream};
use fold_db::fold_db_core::FoldDB;
use mutation_log::DatabaseId;

use super::share::{is_given_direct_r2, DirectLink};
use super::{paths, DevDriver, DevDriverConfig, DevSchedule, DirectRead, DirectWriter};
use crate::host::Host;
use crate::log_sync::personal;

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
    let mut driver = DevDriver::open(DevDriverConfig {
        database_id: id.to_owned(),
        read: DirectRead::new(&super::dev_read_origin()?)?,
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
    let stream_kind = if held.write {
        BundleKind::Direct
    } else if held.propose {
        BundleKind::Proposal
    } else {
        // Read-only members poll without registering a writer stream.
        return driver.admit_reader().await;
    };
    let author = crate::database_author::of(&host.home, id).ok_or("missing local author")?;
    let identity = author.identity();
    let writer = RegisteredStream {
        signer: identity.signer.to_hex(),
        stream: identity.stream.to_hex(),
        first_mutation_seq: 1,
        stream_kind,
    };
    driver.admit_writer(writer, true).await
}

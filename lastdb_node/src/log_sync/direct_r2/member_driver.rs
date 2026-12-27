//! Admit and register an accepted share's writer stream for direct-R2 sync.

use cloud_log_storage::{BundleKind, RegisteredStream};
use fold_db::fold_db_core::FoldDB;
use mutation_log::DatabaseId;

use super::DevDriver;
use crate::host::owned::ReadKey;
use crate::host::Host;
use crate::log_sync::personal;
use crate::share_link::OpenedLink;

/// Resume or announce this device's stream for a shared direct-R2 database.
pub(super) async fn admit(
    host: &Host,
    driver: &mut DevDriver,
    opened: &OpenedLink,
) -> Result<(), String> {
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
    if verified.owner.to_hex() != opened.owner_hex() {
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
    let ReadKey::Given { link, .. } = host
        .owned
        .row_of(&id)
        .ok_or("direct R2 shared database is not registered")?
        .read_key
    else {
        return Ok(false);
    };
    let opened = crate::share_link::open(&link).map_err(|_| "invalid direct R2 share link")?;
    if !opened.is_direct_r2() {
        return Ok(false);
    }
    admit(host, driver, &opened).await?;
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

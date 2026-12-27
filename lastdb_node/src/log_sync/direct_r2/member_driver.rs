//! Admit and register an accepted share's writer stream for direct-R2 sync.

use cloud_log_storage::{BundleKind, RegisteredStream};
use mutation_log::DatabaseId;

use super::DevDriver;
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
    let (held, _) = personal::held(host, &id, &database.store).await?;
    let stream_kind = if held.write {
        BundleKind::Direct
    } else if held.propose {
        BundleKind::Proposal
    } else {
        // Read-only members poll without registering a writer stream.
        return driver.admit_reader().await;
    };
    let author = crate::database_author::of(&host.home, &id).ok_or("missing local author")?;
    let identity = author.identity();
    let writer = RegisteredStream {
        signer: identity.signer.to_hex(),
        stream: identity.stream.to_hex(),
        first_mutation_seq: 1,
        stream_kind,
    };
    driver.admit_writer(writer, true).await
}

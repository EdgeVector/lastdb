//! Create one database, and list and drop its stored objects. Signed as an upload is.

use app_identity_crypto::SigningKey;
use cloud_log_storage::{
    CloudLogCreate, CloudLogCreated, CloudLogDrop, CloudLogDropped, CloudLogList, CloudLogListed,
    CloudLogLocation, CloudLogLocationRequest, CloudLogPrefixActivate, CloudLogPrefixActivated,
    CloudLogPrefixDrop, StoredObject, WriteTarget, CLOUD_LOG_CREATE_PATH, CLOUD_LOG_DROP_PATH,
    CLOUD_LOG_LIST_PATH, CLOUD_LOG_LOCATION_PATH, CLOUD_LOG_PREFIX_ACTIVATE_PATH,
    CLOUD_LOG_PREFIX_DROP_PATH, MAX_CLOUD_LOG_DROP,
};
use mutation_log::SignedEntry;
use reqwest::StatusCode;

use super::{Admission, AdmissionError, DirectWriter};

/// Query `/relay/v5/cloud-log/location` without needing an owner locator first. Answers with the
/// last complete snapshot and its log. A driver follows a move from there.
pub(in crate::log_sync) async fn fetch_location_with(
    relay: &str,
    signing_key: SigningKey,
    database: &str,
) -> Result<CloudLogLocation, AdmissionError> {
    let admission = Admission::new(relay, signing_key)?;
    let request = CloudLogLocationRequest {
        database_id: database.to_owned(),
        moving: false,
    };
    request.validate(database)?;
    let location: CloudLogLocation = admission
        .call(CLOUD_LOG_LOCATION_PATH, database, &request, false)
        .await?;
    location.validate()?;
    Ok(location)
}

impl DirectWriter {
    /// Have the service store the signed creation of `database`, or confirm that it holds it.
    pub(in crate::log_sync) async fn create_database(
        &self,
        database: &str,
        creation: &SignedEntry,
    ) -> Result<(), AdmissionError> {
        let request = CloudLogCreate {
            database_id: database.to_owned(),
            creation: creation.clone(),
        };
        request.validate(database, &self.admission.signer)?;
        let answer: CloudLogCreated = self
            .admission
            .call(CLOUD_LOG_CREATE_PATH, database, &request, false)
            .await?;
        answer.validate(&request)?;
        Ok(())
    }

    /// How many drops the database has seen. `None` when the service offers no cleanup.
    pub(in crate::log_sync) async fn drop_count(
        &self,
        database: &str,
    ) -> Result<Option<u64>, String> {
        let page = self.stored_page(database, None).await?;
        Ok(page.map(|page| page.drops))
    }

    /// Every stored object of the database. `None` when the service offers no cleanup.
    pub(in crate::log_sync) async fn stored_objects(
        &self,
        database: &str,
    ) -> Result<Option<Vec<StoredObject>>, String> {
        let (mut objects, mut after) = (Vec::new(), None::<String>);
        loop {
            let Some(page) = self.stored_page(database, after.clone()).await? else {
                return Ok(None);
            };
            objects.extend(page.objects);
            if page.next.is_none() {
                return Ok(Some(objects));
            }
            if page.next == after {
                return Err("direct R2 list does not advance".into());
            }
            after = page.next;
        }
    }

    /// Remove objects that the named snapshot replaces. False when the service refuses because
    /// the database moved on.
    pub(in crate::log_sync) async fn drop_stored(
        &self,
        database: &str,
        revision: u64,
        manifest_id: &str,
        targets: Vec<WriteTarget>,
    ) -> Result<bool, super::AdmissionError> {
        let request = CloudLogDrop {
            owner_locator: self.owner_locator.clone(),
            prefix: self.prefix.clone(),
            database_id: database.to_owned(),
            revision,
            manifest_id: manifest_id.to_owned(),
            targets,
        };
        request.validate(database)?;
        let answer: Option<CloudLogDropped> = self
            .admission
            .call_unless(
                CLOUD_LOG_DROP_PATH,
                database,
                &request,
                StatusCode::CONFLICT,
            )
            .await?;
        Ok(answer.is_some())
    }

    /// Fetch the active R2 prefix and epoch for `database` from DynamoDB via `frame_relay`, and
    /// the last complete snapshot while the next one is on its way.
    pub(in crate::log_sync) async fn fetch_location(
        &self,
        database: &str,
    ) -> Result<CloudLogLocation, AdmissionError> {
        self.look_location(database).await.map(|(at, _)| at)
    }

    /// [`Self::fetch_location`], with the time of the relay in milliseconds if it gave one.
    pub(in crate::log_sync) async fn look_location(
        &self,
        database: &str,
    ) -> Result<(CloudLogLocation, Option<u64>), AdmissionError> {
        let request = CloudLogLocationRequest {
            database_id: database.to_owned(),
            moving: true,
        };
        request.validate(database)?;
        let (location, relay_ms): (CloudLogLocation, _) = self
            .admission
            .call_dated(CLOUD_LOG_LOCATION_PATH, database, &request)
            .await?;
        location.validate()?;
        Ok((location, relay_ms))
    }

    /// Atomically activate a staged snapshot prefix (owner CAS on `expected_epoch`).
    pub(in crate::log_sync) async fn activate_prefix(
        &self,
        database: &str,
        expected_epoch: u64,
        prefix: &str,
    ) -> Result<CloudLogPrefixActivated, AdmissionError> {
        let request = CloudLogPrefixActivate {
            owner_locator: self.owner_locator.clone(),
            database_id: database.to_owned(),
            expected_epoch,
            prefix: prefix.to_owned(),
            open: false,
            ends: Vec::new(),
        };
        self.activate(database, &request).await
    }

    /// Move the log to `prefix`, whose snapshot is still to come. `ends` names a log file of
    /// each stream on the old prefix.
    pub(in crate::log_sync) async fn open_prefix(
        &self,
        database: &str,
        expected_epoch: u64,
        prefix: &str,
        mut ends: Vec<WriteTarget>,
    ) -> Result<CloudLogPrefixActivated, AdmissionError> {
        ends.truncate(MAX_CLOUD_LOG_DROP);
        let request = CloudLogPrefixActivate {
            owner_locator: self.owner_locator.clone(),
            database_id: database.to_owned(),
            expected_epoch,
            prefix: prefix.to_owned(),
            open: true,
            ends,
        };
        self.activate(database, &request).await
    }

    async fn activate(
        &self,
        database: &str,
        request: &CloudLogPrefixActivate,
    ) -> Result<CloudLogPrefixActivated, AdmissionError> {
        request.validate(database)?;
        self.admission
            .call(CLOUD_LOG_PREFIX_ACTIVATE_PATH, database, request, false)
            .await
    }

    /// Remove objects belonging to a retired prefix (or legacy namespace once a prefix is active).
    pub(in crate::log_sync) async fn drop_retired_prefix(
        &self,
        database: &str,
        prefix: Option<String>,
        targets: Vec<WriteTarget>,
    ) -> Result<bool, AdmissionError> {
        let request = CloudLogPrefixDrop {
            owner_locator: self.owner_locator.clone(),
            database_id: database.to_owned(),
            prefix,
            targets,
        };
        request.validate(database)?;
        let answer: Option<CloudLogDropped> = self
            .admission
            .call_unless(
                CLOUD_LOG_PREFIX_DROP_PATH,
                database,
                &request,
                StatusCode::CONFLICT,
            )
            .await?;
        Ok(answer.is_some())
    }

    async fn stored_page(
        &self,
        database: &str,
        after: Option<String>,
    ) -> Result<Option<CloudLogListed>, super::AdmissionError> {
        let request = CloudLogList {
            owner_locator: self.owner_locator.clone(),
            database_id: database.to_owned(),
            after,
        };
        request.validate(database)?;
        self.admission
            .call_unless(
                CLOUD_LOG_LIST_PATH,
                database,
                &request,
                StatusCode::NOT_FOUND,
            )
            .await
    }
}

//! List and drop the stored objects of one database. Signed as an upload is.

use cloud_log_storage::{
    CloudLogDrop, CloudLogDropped, CloudLogList, CloudLogListed, StoredObject, WriteTarget,
    CLOUD_LOG_DROP_PATH, CLOUD_LOG_LIST_PATH,
};
use reqwest::StatusCode;

use super::DirectWriter;

impl DirectWriter {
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
            prefix: None,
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

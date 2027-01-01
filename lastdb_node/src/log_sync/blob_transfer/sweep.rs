//! `attachment/list`: what attachments the relay holds of a database, including missing-object
//! verification on hosted LastDB Cloud endpoints.

use std::collections::BTreeMap;

use relay_protocol::{AttachmentList, BlobListAnswer, BlobListRequest, BlobListed};

use crate::log_sync::relay::RelayClient;

/// Maximum total blobs accepted across all pages of one `blob.list` scan.
const MAX_LISTED_BLOBS: usize = 1_000_000;

#[derive(Default)]
pub(in crate::log_sync) struct FileInventory {
    pub(in crate::log_sync) available: BTreeMap<String, u64>,
    pub(in crate::log_sync) missing: BTreeMap<String, Option<String>>,
}

impl RelayClient {
    /// Only configured LastDB Cloud endpoints verify stored files and accept
    /// snapshot cleanup handoffs. Local file and log upload flags do not opt in.
    pub(in crate::log_sync) fn uses_hosted_snapshot_files(&self) -> bool {
        crate::profile::endpoints::environment_for_cloud_api_url(&self.base).is_some()
    }

    pub(in crate::log_sync) async fn snapshot_inventory(
        &self,
        database_id: &str,
    ) -> Result<FileInventory, String> {
        self.inventory(database_id, self.uses_hosted_snapshot_files())
            .await
    }

    async fn inventory(&self, database_id: &str, verify: bool) -> Result<FileInventory, String> {
        use relay_protocol::{
            snapshot_files::{Request, SnapshotFiles},
            Route,
        };
        let mut found = FileInventory::default();
        let mut count = 0usize;
        let mut after: Option<String> = None;
        loop {
            let request = BlobListRequest {
                database_id: database_id.to_owned(),
                after: after.clone(),
            };
            let mut missing = BTreeMap::new();
            let BlobListAnswer { blobs: page, next } = if verify {
                let ask = Request {
                    verify_files: request,
                };
                let (checked, _) = self
                    .call_at::<SnapshotFiles>(&ask, Route::AttachmentList.path(), None)
                    .await?;
                missing = checked.missing;
                checked.page
            } else {
                self.call::<AttachmentList>(&request).await?
            };
            validate_blob_page(&page, after.as_deref())?;
            count = count.saturating_add(page.len());
            if count > MAX_LISTED_BLOBS {
                return Err("relay blob.list exceeded 1000000 blobs".into());
            }
            let last_digest = page.last().map(|blob| blob.blob_id.clone());
            for blob in page {
                if let Some(name) = missing.remove(&blob.blob_id) {
                    if name
                        .as_ref()
                        .is_some_and(|name| !relay_protocol::is_hex64(name))
                    {
                        return Err("invalid missing attachment name".into());
                    }
                    found.missing.insert(blob.blob_id, name);
                } else {
                    found.available.insert(blob.blob_id, blob.bytes);
                }
            }
            if !missing.is_empty() {
                return Err("file inventory names an object outside this page".into());
            }
            let Some(next) = next else {
                return Ok(found);
            };
            mutation_log::Hex32::from_hex(&next)
                .map_err(|_| "relay blob.list returned an invalid next cursor".to_owned())?;
            let Some(last) = last_digest else {
                return Err("relay blob.list returned a next cursor for an empty page".into());
            };
            if next != last {
                return Err("relay blob.list next cursor does not match the last digest".into());
            }
            after = Some(last);
        }
    }
}

fn validate_blob_page(page: &[BlobListed], after: Option<&str>) -> Result<(), String> {
    let mut prev = after;
    for blob in page {
        mutation_log::Hex32::from_hex(&blob.blob_id)
            .map_err(|_| "relay blob.list returned an invalid blob digest".to_owned())?;
        if prev.is_some_and(|floor| blob.blob_id.as_str() <= floor) {
            return Err("relay blob.list returned digests out of ascending order".into());
        }
        prev = Some(&blob.blob_id);
    }
    Ok(())
}

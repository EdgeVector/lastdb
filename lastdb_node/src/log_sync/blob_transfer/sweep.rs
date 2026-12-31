//! `blob.list` and `blob.drop`: what the relay holds of a database, and the drop of the stored
//! files that nothing names.

use std::collections::BTreeMap;

use relay_protocol::{
    BlobDrop, BlobDropRequest, BlobList, BlobListAnswer, BlobListRequest, BlobListed, ErrorCode,
};

use crate::log_sync::relay::{CallError, RelayClient};

/// The most digests one `blob.drop` names.
pub(in crate::log_sync) const DROP_BATCH: usize = relay_protocol::MAX_DROP_DIGESTS;
/// A stream and the sequence number of its head, as a `blob.drop` names it.
pub(in crate::log_sync) type HeadAt = relay_protocol::StreamPosition;

/// What one `blob.drop` did: stored files the relay dropped in this call (`dropped`), the bytes
/// it released for them (`released_bytes`), and digests of the call that the relay did not hold,
/// dropped earlier or never there (`absent`).
pub(in crate::log_sync) type Dropped = relay_protocol::BlobDropAnswer;

/// True when `error` is the answer of a relay whose stream heads moved since the caller listed
/// them: HTTP 409 with the code `heads`.
fn heads_moved(error: &CallError) -> bool {
    error
        .refusal(409)
        .is_some_and(|answer| answer.code == ErrorCode::Heads)
}

/// Maximum total blobs accepted across all pages of one `blob.list` scan.
const MAX_LISTED_BLOBS: usize = 1_000_000;

#[derive(Default)]
pub(in crate::log_sync) struct FileInventory {
    pub(in crate::log_sync) available: BTreeMap<String, u64>,
    pub(in crate::log_sync) missing: BTreeMap<String, Option<String>>,
}

impl RelayClient {
    /// Every committed blob of the database on the relay, all pages: digest to length.
    pub(in crate::log_sync) async fn blob_list(
        &self,
        database_id: &str,
    ) -> Result<BTreeMap<String, u64>, String> {
        Ok(self.inventory(database_id, false).await?.available)
    }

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
        use relay_protocol::snapshot_files::{Request, SnapshotFiles};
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
                let checked = self
                    .call_at::<SnapshotFiles>(
                        &Request {
                            verify_files: request,
                        },
                        self.file_list_path(),
                        None,
                    )
                    .await
                    .map(|(answer, _)| answer)?;
                missing = checked.missing;
                checked.page
            } else {
                self.call_at::<BlobList>(&request, self.file_list_path(), None)
                    .await
                    .map(|(answer, _)| answer)?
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

    /// Ask the relay to drop the blobs `sha256` (at most [`DROP_BATCH`]) on the condition that
    /// the head of the snapshot stream is `snapshot` and every stream in `heads` still ends where
    /// it is named. `None` when a stream was not as named: the relay dropped nothing, and the
    /// caller computes its list again. The relay refuses the manifest that the snapshot entry
    /// names. The caller keeps the account of what was released (`personal::sweep_count`): the
    /// client asks again by itself after a lost answer, and the second answer then says `absent`.
    pub(in crate::log_sync) async fn blob_drop(
        &self,
        database_id: &str,
        snapshot: &HeadAt,
        heads: &[HeadAt],
        blob_id: &[String],
    ) -> Result<Option<(Dropped, bool)>, String> {
        let request = BlobDropRequest {
            database_id: database_id.to_owned(),
            snapshot: snapshot.clone(),
            heads: heads.to_vec(),
            blob_id: blob_id.to_vec(),
        };
        match self
            .call_at::<BlobDrop>(&request, self.file_drop_path(), None)
            .await
        {
            Ok(pair) => Ok(Some(pair)),
            Err(error) if heads_moved(&error) => Ok(None),
            Err(error) => Err(error.message),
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

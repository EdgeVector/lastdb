//! Moving a blob between a file and the relay without holding it in memory.
//!
//! `blob.put` streams the file to the presigned upload URL in chunks via
//! positional reads (`read_at`). `blob.get` (in [`download`]) streams the
//! presigned download into a part file next to the destination, hashing as the
//! bytes pass, and renames it into place only when the size and SHA-256 match.
//! Memory use does not depend on the size of the blob.
//!
//! A transfer fails when the connection stalls, not when it is slow. A download also replaces a
//! connection that trickles and continues at the same byte (see [`relay_transfer`], the one
//! uploader and the one downloader of the node and the relay probe).

mod download;
mod put;
mod sweep;
mod url_guard;

pub(in crate::log_sync) use download::BlobFetchError;
pub(in crate::log_sync) use put::is_quota_bytes;
pub(super) use relay_transfer::describe;
pub(super) use sweep::{Dropped, FileInventory, HeadAt, DROP_BATCH};
pub(super) use url_guard::dns_resolver;

use std::path::Path;

use tokio::fs;

use super::relay::RelayClient;
use put::PutRoute;
use relay_protocol::Route;

impl RelayClient {
    /// File upload path. Direct Sync uses `attachment/put`; classic homes keep `blob/put`.
    pub(super) fn file_put_path(&self) -> &'static str {
        if self.attachment_routes {
            Route::AttachmentPut.path()
        } else {
            Route::BlobPut.path()
        }
    }

    /// File download path. Direct Sync uses `attachment/get`; classic homes keep `blob/get`.
    pub(super) fn file_get_path(&self) -> &'static str {
        if self.attachment_routes {
            Route::AttachmentGet.path()
        } else {
            Route::BlobGet.path()
        }
    }

    /// File listing path. Direct Sync uses `attachment/list`; classic homes keep `blob/list`.
    pub(super) fn file_list_path(&self) -> &'static str {
        if self.attachment_routes {
            Route::AttachmentList.path()
        } else {
            Route::BlobList.path()
        }
    }

    /// File drop path. Direct Sync uses `attachment/drop`; classic homes keep `blob/drop`.
    pub(super) fn file_drop_path(&self) -> &'static str {
        if self.attachment_routes {
            Route::AttachmentDrop.path()
        } else {
            Route::BlobDrop.path()
        }
    }
}

/// Starts the error of a `blob.put` begin that the relay refused for the size of the blob.
/// The relay answered HTTP 400 with code `invalid_request` and field `bytes`: it holds a limit
/// on one blob, and this blob is over it. The relay does not say what the limit is.
pub(super) const SIZE_REFUSED: &str = "the relay refused the blob size";

pub(super) enum RawSource<'a> {
    File(fs::File, u64),
    Bytes(&'a [u8]),
}

impl RelayClient {
    /// Send signed filenames only to a configured LastDB Cloud relay or
    /// the explicitly opted-in local reference relay.
    pub(in crate::log_sync) fn uses_named_files(&self) -> bool {
        Self::named_files_at(&self.base)
    }

    pub(in crate::log_sync) fn named_files_at(base: &str) -> bool {
        crate::profile::endpoints::environment_for_cloud_api_url(base).is_some()
            || (crate::cloud::is_loopback_http_url(base)
                && std::env::var("LASTDB_NAMED_FILES_LOCAL").as_deref() == Ok("1"))
    }

    /// Configured hosted relays use the log upload route. Explicit loopback
    /// reference relays opt in for proof runs with `LASTDB_HOSTED_LOG_PUT=1`.
    pub(in crate::log_sync) fn uses_hosted_log_put(&self) -> bool {
        crate::profile::endpoints::environment_for_cloud_api_url(&self.base).is_some()
            || (crate::cloud::is_loopback_http_url(&self.base)
                && std::env::var("LASTDB_HOSTED_LOG_PUT").ok().as_deref() == Some("1"))
    }

    /// Put the file at `source` on the relay: `blob.put` begin, the presigned
    /// upload streamed from the file, commit.
    pub(super) async fn blob_put(
        &self,
        database_id: &str,
        blob_id: &str,
        source: &Path,
    ) -> Result<(), String> {
        let file = fs::File::open(source)
            .await
            .map_err(|e| format!("blob file: {e}"))?;
        let name = if self.uses_named_files()
            && source.parent().is_some_and(|p| p.ends_with("file-blobs"))
        {
            Some(
                source
                    .file_name()
                    .and_then(|n| n.to_str())
                    .filter(|n| relay_protocol::is_hex64(n))
                    .ok_or("invalid stored attachment filename")?,
            )
        } else {
            None
        };
        self.put_open_file(database_id, blob_id, file, PutRoute::ATTACHMENT, name)
            .await
    }

    /// Stream a linked file's encrypted spool before acknowledging its write.
    pub(super) async fn blob_put_named(
        &self,
        database_id: &str,
        blob_id: &str,
        source: &Path,
        name: &str,
    ) -> Result<(), String> {
        if !self.uses_named_files() || !relay_protocol::is_hex64(name) {
            return Err("invalid linked file upload".into());
        }
        let mut options = fs::OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let file = options
            .open(source)
            .await
            .map_err(|_| "cannot open the linked file upload")?;
        let metadata = file
            .metadata()
            .await
            .map_err(|_| "cannot check the linked file upload")?;
        if !crate::offline_home::is_private_file(&metadata) {
            return Err("linked file upload is not private".into());
        }
        self.put_open_file(database_id, blob_id, file, PutRoute::ATTACHMENT, Some(name))
            .await
    }

    /// Snapshot files are already open. Record attachments use the default placement.
    pub(super) async fn put_snapshot_file(
        &self,
        database_id: &str,
        blob_id: &str,
        file: fs::File,
    ) -> Result<(), String> {
        self.put_open_file(database_id, blob_id, file, PutRoute::SNAPSHOT, None)
            .await
    }

    /// Seed a missing attachment for an older database on the ordinary file route.
    pub(super) async fn put_attachment_bytes(
        &self,
        database_id: &str,
        blob_id: &str,
        data: &[u8],
        name: Option<&str>,
    ) -> Result<(), String> {
        self.put_raw(
            database_id,
            blob_id,
            data.len() as u64,
            RawSource::Bytes(data),
            PutRoute::ATTACHMENT,
            name,
        )
        .await
    }

    /// Snapshot manifests and in-memory snapshot sidecars (not edit-log segments).
    pub(super) async fn put_snapshot_bytes(
        &self,
        database_id: &str,
        blob_id: &str,
        data: &[u8],
    ) -> Result<(), String> {
        self.put_raw(
            database_id,
            blob_id,
            data.len() as u64,
            RawSource::Bytes(data),
            PutRoute::SNAPSHOT,
            None,
        )
        .await
    }

    /// Signed mutation segments on the recovery / hosted log-put path (never staged).
    pub(super) async fn put_recovery_bytes(
        &self,
        database_id: &str,
        blob_id: &str,
        data: &[u8],
    ) -> Result<(), String> {
        self.put_raw(
            database_id,
            blob_id,
            data.len() as u64,
            RawSource::Bytes(data),
            PutRoute::SEGMENT,
            None,
        )
        .await
    }
}

//! `blob.put` for a file on disk, streamed in chunks, and the proof that the store verifies an upload.
//!
//! The upload in `relay.rs` holds each blob in memory (the timed blobs are a few tens of MiB and
//! are generated in memory). `blob_put_file` moves a file of any size through the node's uploader,
//! which reads the file in chunks, so memory does not grow with the file. Every download of the
//! probe goes to a file through the node's downloader (`RelayClient::blob_get`).

use std::path::Path;
use std::sync::Arc;

use app_identity_crypto::hex_lower;
use relay_protocol::{BlobPut, BlobPutStage};
use sha2::{Digest, Sha256};
use tokio::fs;

use crate::ledger::Ledger;
use crate::relay::RelayClient;

impl RelayClient {
    /// Prove that the store, not the client, verifies an upload: begin a blob of `body`, then send
    /// the upload three wrong ways and expect each refused with a 4xx (the header left out, other
    /// bytes of the same length under the returned checksum, a different checksum value), then send
    /// it right and commit. Returns how many wrong uploads were refused.
    pub async fn prove_upload_verified(&self, body: &[u8], ledger: &Ledger) -> Result<u32, String> {
        let blob_id = hex_lower(&Sha256::digest(body));
        let size = body.len() as u64;
        let begin = self
            .call::<BlobPut>(&self.blob_put_request(&blob_id, size, BlobPutStage::Begin))
            .await?;
        let upload = begin.upload.ok_or("blob.put begin has no upload.url")?;
        let url = upload.url;
        relay_transfer::validate_presigned_url(&self.base, &url)?;
        let headers: Vec<(String, String)> = upload
            .headers
            .into_iter()
            .filter(|(name, _)| !name.eq_ignore_ascii_case("content-length"))
            .collect();
        let is_checksum =
            |name: &str| name.eq_ignore_ascii_case(relay_protocol::CHECKSUM_SHA256_HEADER);
        let checksum = headers
            .iter()
            .find(|(name, _)| is_checksum(name))
            .map(|(_, value)| value.clone())
            .ok_or("blob.put begin returned no x-amz-checksum-sha256 header")?;
        let mut other_bytes = body.to_vec();
        other_bytes[0] ^= 0xff;
        let flipped = flip_first_base64_char(&checksum)?;
        let mut other_checksum = headers.clone();
        for (name, value) in &mut other_checksum {
            if is_checksum(name) {
                *value = flipped.clone();
            }
        }
        let without: Vec<_> = headers
            .iter()
            .filter(|(name, _)| !is_checksum(name))
            .cloned()
            .collect();
        let mut refused = 0;
        for (label, wrong) in [
            (
                "header left out",
                self.send_put_once(&url, &without, body.to_vec()).await?,
            ),
            (
                "other bytes",
                self.send_put_once(&url, &headers, other_bytes).await?,
            ),
            (
                "other checksum",
                self.send_put_once(&url, &other_checksum, body.to_vec())
                    .await?,
            ),
        ] {
            if !wrong.is_client_error() {
                return Err(format!(
                    "upload with {label} must be refused with a 4xx, got HTTP {wrong}"
                ));
            }
            refused += 1;
        }
        let right = self.send_put_once(&url, &headers, body.to_vec()).await?;
        if !right.is_success() {
            return Err(format!("upload with the returned headers: HTTP {right}"));
        }
        self.call::<BlobPut>(&self.blob_put_request(&blob_id, size, BlobPutStage::Commit))
            .await?;
        ledger.blob(&self.database_hex, &blob_id, size);
        Ok(refused)
    }

    async fn send_put_once(
        &self,
        url: &str,
        headers: &[(String, String)],
        data: Vec<u8>,
    ) -> Result<reqwest::StatusCode, String> {
        let mut req = self.http.put(url).body(data);
        for (name, value) in headers {
            req = req.header(name.as_str(), value.as_str());
        }
        req.send()
            .await
            .map(|resp| resp.status())
            .map_err(|e| format!("blob upload: {e}"))
    }

    /// `blob.put` begin, the presigned upload streamed from `source` through the node's uploader
    /// (`relay_transfer::put_presigned`), commit.
    pub async fn blob_put_file(
        &self,
        blob_id: &str,
        source: &Path,
        ledger: &Ledger,
    ) -> Result<(), String> {
        let file = fs::File::open(source)
            .await
            .map_err(|e| format!("blob file: {e}"))?;
        let size = file
            .metadata()
            .await
            .map_err(|e| format!("blob file: {e}"))?
            .len();
        let begin = self
            .call::<BlobPut>(&self.blob_put_request(blob_id, size, BlobPutStage::Begin))
            .await?;
        if begin.upload.is_none() && begin.blob_id == blob_id {
            ledger.blob(&self.database_hex, blob_id, size);
            return Ok(());
        }
        let upload = begin.upload.ok_or("blob.put begin has no upload.url")?;
        let source = relay_transfer::UploadSource::File {
            file: Arc::new(file.into_std().await),
            start: 0,
            size,
        };
        self.upload(&upload.url, &upload.headers, &source, size)
            .await?;
        self.call::<BlobPut>(&self.blob_put_request(blob_id, size, BlobPutStage::Commit))
            .await?;
        ledger.blob(&self.database_hex, blob_id, size);
        Ok(())
    }
}

fn flip_first_base64_char(checksum: &str) -> Result<String, String> {
    let mut chars = checksum.chars();
    let first = chars
        .next()
        .ok_or_else(|| "empty x-amz-checksum-sha256 header".to_owned())?;
    let replacement = if first == 'A' { 'B' } else { 'A' };
    Ok(format!("{replacement}{}", chars.as_str()))
}

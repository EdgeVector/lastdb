//! Put the sealed files of signed entries on the attachment relay.

use std::path::Path;

use super::relay::RelayClient;

/// The signed digest and the actual file to stream. A linked attachment
/// takes its private remote name from the signed write, never its spool path.
///
/// Chunk envelopes set `parent_digest` to the transfer-manifest digest named
/// by `body.file`, so partition/segment upload keeps them with that entry.
#[derive(Clone, Copy)]
pub(super) struct UploadFile<'a> {
    pub(super) blob_id: &'a str,
    pub(super) path: &'a Path,
    pub(super) name: Option<&'a str>,
    pub(super) parent_digest: Option<&'a str>,
}

/// Upload the sealed files of a log file before the file that names them.
pub(super) async fn put_attachment_files(
    client: &RelayClient,
    database_id: &str,
    files: &[UploadFile<'_>],
) -> Result<(), String> {
    for file in files {
        if let Some(name) = file.name {
            client
                .blob_put_named(database_id, file.blob_id, file.path, name)
                .await?;
        } else {
            client
                .blob_put(database_id, file.blob_id, file.path)
                .await?;
        }
    }
    Ok(())
}

//! Validate the optional chunked-file transfer section of an accepted body.

use fold_db::record_value::FileChunks;

type AcceptedBody = fold_db::storage::disk_backup::accepted::AcceptedBody<'static>;

pub(super) type ChunkXfer = (
    Option<FileChunks>,
    Option<Vec<String>>,
    Option<Vec<u64>>,
    Option<u64>,
);

const BAD: &str = "a sealed entry holds a body that is not an accepted write";

pub(super) fn chunk_transfer(body: &AcceptedBody) -> Result<ChunkXfer, String> {
    let Some(section) = &body.file else {
        return Ok((None, None, None, None));
    };
    match (
        &section.chunks,
        &section.transfer_blobs,
        &section.transfer_bytes,
        section.manifest_bytes,
    ) {
        (None, None, None, None) => Ok((None, None, None, None)),
        (Some(chunks), Some(blobs), Some(sizes), Some(manifest_bytes)) => {
            let marker_size = section.size.ok_or(BAD)?;
            if !body.crit.iter().any(|c| c == "file.chunks")
                || !chunks.is_well_formed(marker_size)
                || blobs.len() != chunks.chunks.len()
                || sizes.len() != chunks.chunks.len()
                || blobs.iter().any(|b| !relay_protocol::is_hex64(b))
                || sizes.iter().any(|&n| n == 0)
                || manifest_bytes == 0
            {
                return Err(BAD.into());
            }
            Ok((
                Some(chunks.as_ref().clone()),
                Some(blobs.as_ref().clone()),
                Some(sizes.as_ref().clone()),
                Some(manifest_bytes),
            ))
        }
        _ => Err(BAD.into()),
    }
}

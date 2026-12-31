//! Read the log and the snapshot of a database again, for what a later entry wrote over in the
//! store.

use std::path::Path;

use app_identity_crypto::VerifyingKey;
use cloud_log_storage::{
    decode_overlapping_bundle, BundleCursor, BundleIndex, DecodedBundle, OwnedDatabase,
    RegisteredStream, StreamRegistry, FIRST_BUNDLE_INDEX,
};
use fold_db::fold_db_core::mutation_manager::ReplayStreamHead;
use futures::future::BoxFuture;
use futures::stream::FuturesOrdered;
use futures::{FutureExt, StreamExt};
use mutation_log::{DatabaseId, NodeKey, SignedEntry, StreamId};
use relay_protocol::{segment_frames, MAX_SEGMENT_BYTES};

use super::{snapshot, Source};
use crate::log_sync::direct_r2::paths;
use crate::log_sync::direct_r2::read::LogFile;
use crate::log_sync::personal::direct_snapshot::{files, SelectedSnapshot};

/// Log files asked for at once.
const FILES_AT_ONCE: usize = 4;

/// The log that a pass reads, and its writers.
#[derive(Clone, Copy)]
pub(in crate::log_sync) struct Log<'a> {
    pub source: Source<'a>,
    pub roster: &'a StreamRegistry,
}

impl Log<'_> {
    /// Give `each` the entries of `stream` that this log holds, in order, up to the applied
    /// `head`. What the log no longer holds is in its snapshot.
    ///
    /// # Errors
    /// Refuses transport failures, a broken chain, and a log that differs from the applied one.
    pub(in crate::log_sync) async fn replay(
        &self,
        database: DatabaseId,
        stream: &RegisteredStream,
        head: &ReplayStreamHead,
        mut each: impl FnMut(SignedEntry) + Send,
    ) -> Result<(), String> {
        let mut next = Some(FIRST_BUNDLE_INDEX);
        let mut running: FuturesOrdered<BoxFuture<'_, Result<LogFile, String>>> =
            FuturesOrdered::new();
        let mut at = None;
        loop {
            while running.len() < FILES_AT_ONCE {
                let Some(index) = next else { break };
                next = index.checked_next();
                running.push_back(self.file(database, stream, index).boxed());
            }
            let file = match running.next().await {
                Some(Ok(LogFile::Found(file))) => file,
                Some(Ok(LogFile::Missing)) | None => return Ok(()),
                Some(Ok(LogFile::Larger)) => {
                    return Err("direct R2 log file exceeds its size limit".into());
                }
                Some(Err(error)) => return Err(error),
            };
            let file = match at {
                Some(at) => decode_overlapping_bundle(&file.bytes, at)?,
                None => first_file(&file.bytes, database, stream)?,
            };
            at = Some(file.next());
            for entry in file.entries {
                let seq = entry.header().seq;
                if seq > head.seq {
                    return Ok(());
                }
                if seq == head.seq && entry.id().to_hex() != head.hash {
                    return Err("the direct R2 log differs from the applied one".into());
                }
                each(entry);
                if seq == head.seq {
                    return Ok(());
                }
            }
        }
    }

    async fn file(
        &self,
        database: DatabaseId,
        stream: &RegisteredStream,
        index: BundleIndex,
    ) -> Result<LogFile, String> {
        let object = paths::bundle_key(
            self.source.locator,
            &database.to_hex(),
            &self.roster.generation,
            &stream.stream,
            index,
            self.source.prefix,
        )?;
        let limit = MAX_SEGMENT_BYTES as usize;
        self.source
            .read
            .open_file(&object, self.source.key, limit)
            .await
    }

    /// The verified snapshot that this log follows. `None` before it is published.
    ///
    /// # Errors
    /// Refuses transport failures and an unverified snapshot.
    pub(in crate::log_sync) async fn snapshot(
        &self,
        database_id: &str,
        owner: NodeKey,
    ) -> Result<Option<SelectedSnapshot>, String> {
        let owner =
            VerifyingKey::from_bytes(owner.as_bytes()).map_err(|_| "bad direct R2 owner key")?;
        let found = snapshot::select(&self.source, database_id, &owner).await?;
        Ok(found.map(|(selected, _)| selected))
    }

    /// Write the files of `snapshot` to the new folder `data`.
    ///
    /// # Errors
    /// Refuses transport failures, damaged files and local storage failures.
    pub(in crate::log_sync) async fn stage(
        &self,
        database_id: &str,
        snapshot: &SelectedSnapshot,
        data: &Path,
    ) -> Result<(), String> {
        let owned = OwnedDatabase {
            database_id: database_id.to_owned(),
            creation_id: self.roster.creation_id.clone(),
        };
        let Source {
            read,
            locator,
            prefix,
            key,
            ..
        } = self.source;
        files::stage_with_key_at(read, locator, prefix, key, &owned, snapshot, data).await
    }
}

/// Decode log file 1 of `stream`. Its first entry says where this log starts.
fn first_file(
    opened: &[u8],
    database: DatabaseId,
    stream: &RegisteredStream,
) -> Result<DecodedBundle, String> {
    let frames = segment_frames(opened).ok_or("invalid direct R2 bundle framing")?;
    let first = frames.first().ok_or("empty direct R2 bundle")?;
    let entry = SignedEntry::from_frame(first).map_err(|error| error.to_string())?;
    let header = entry.header();
    let start = BundleCursor {
        database,
        signer: NodeKey::from_hex(&stream.signer).map_err(|_| "bad direct R2 signer")?,
        stream: StreamId::from_hex(&stream.stream).map_err(|_| "bad direct R2 stream")?,
        next_bundle_index: FIRST_BUNDLE_INDEX,
        next_mutation_seq: header.seq,
        previous: header.prev,
    };
    decode_overlapping_bundle(opened, start)
}

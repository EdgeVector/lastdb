//! Read the replay floor and local clocks in the write's pinned transaction.

use super::super::{decode_author, schema_inv, LocalAuthor, LOCAL_AUTHOR_KEY};
use super::{
    chain_key, read_err, writer_hex, LocalEntry, Metadata, ReplayStamp, ReplayTarget, Res,
    SchemaError, WINNER_SLOT,
};
use crate::schema::types::MutationAuthorClockState;
use crate::storage::format::mutation_author_clock_key;

pub(crate) struct LocalWriteState {
    pub(crate) previous: Option<LocalEntry>,
    pub(crate) existing_floor: Option<u64>,
    pub(crate) clock: MutationAuthorClockState,
    pub(crate) author: LocalAuthor,
}

impl Metadata {
    /// Fetch the control rows with the first page of winners, including for an
    /// empty target list during replay. The transaction still sees queued writes.
    pub(crate) async fn local_write_state(
        &self,
        writer: &str,
        captured: bool,
        rows: &[(ReplayTarget<'_>, Option<&'static str>)],
    ) -> Res<LocalWriteState> {
        self.require_replay_scope()?;
        let device = captured.then(|| self.capture_device()).transpose()?;
        let clock_key = mutation_author_clock_key(writer);
        let mut pages = rows.chunks(1024);
        let mut keys = winner_keys(pages.next().unwrap_or_default());
        keys.push(LOCAL_AUTHOR_KEY.as_bytes().to_vec());
        keys.push(clock_key.as_bytes().to_vec());
        if let Some(device) = device {
            keys.push(chain_key(device).into_bytes());
        }
        let mut values = self.read_clock_rows(keys).await?;
        // Pop in reverse order, after checking that the whole page arrived.
        let previous = if let Some(device) = device {
            let head = values.pop().expect("chain slot");
            self.resolve_local_head(writer, device, head.as_deref())
                .await?
        } else {
            None
        };
        let clock = values.pop().expect("clock slot");
        let author = values.pop().expect("author slot");
        let mut existing_floor = winner_floor(values)?;
        for page in pages {
            let stamps = self.read_clock_rows(winner_keys(page)).await?;
            existing_floor = existing_floor.max(winner_floor(stamps)?);
        }
        let clock = clock
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()
            .map_err(|e| schema_inv(format!("metadata get {clock_key}: {e}")))?
            .unwrap_or_default();
        Ok(LocalWriteState {
            previous,
            existing_floor,
            clock,
            author: decode_author(author.as_deref())?,
        })
    }

    pub(super) async fn resolve_local_head(
        &self,
        writer: &str,
        device: &str,
        held: Option<&[u8]>,
    ) -> Res<Option<LocalEntry>> {
        if let Some(bytes) = held {
            return serde_json::from_slice(bytes).map(Some).map_err(read_err);
        }
        let spool = self.runtime.accepted_status();
        let stream = format!("{}:{device}", writer_hex(writer)?);
        match self.replay_stream_head(&stream).await? {
            Some(sent) if sent.seq == spool.head && spool.acked == spool.head => {
                Ok(Some(LocalEntry {
                    seq: sent.seq,
                    hash: sent.hash,
                    time: sent.time_ms,
                }))
            }
            // No entry of this device's stream is in this home: the stream starts here. A spool
            // that holds a position then came with the files of another device's snapshot, and
            // the restore empties it before this device captures a write. (A spool of this
            // device's own writes is committed with its chain row, so it is never in this arm.)
            None => Ok(None),
            Some(_) => Err(SchemaError::Blocked(
                "the spool holds writes that an older build made and did not send, and this \
                 build cannot send them; start the build that made them, wait until it has \
                 sent them, then start this build"
                    .into(),
            )),
        }
    }

    async fn read_clock_rows(&self, keys: Vec<Vec<u8>>) -> Res<Vec<Option<Vec<u8>>>> {
        let count = keys.len();
        let values = self.store.get_many(keys).await.map_err(read_err)?;
        if values.len() != count {
            return Err(SchemaError::InvalidData(
                "incomplete local clock read".into(),
            ));
        }
        Ok(values)
    }
}

fn winner_keys(rows: &[(ReplayTarget<'_>, Option<&'static str>)]) -> Vec<Vec<u8>> {
    let mut keys = Vec::with_capacity(rows.len() + 3);
    keys.extend(
        rows.iter()
            .map(|(target, slot)| target.key(slot.unwrap_or(WINNER_SLOT)).into_bytes()),
    );
    keys
}

fn winner_floor(values: Vec<Option<Vec<u8>>>) -> Res<Option<u64>> {
    let mut floor = None;
    for bytes in values.into_iter().flatten() {
        let stamp: ReplayStamp = serde_json::from_slice(&bytes).map_err(read_err)?;
        floor = floor.max(Some(stamp.time_ms));
    }
    Ok(floor)
}

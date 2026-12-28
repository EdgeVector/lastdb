//! A missing range is a reason to consult the signed snapshot. It is never
//! permission to advance a local cursor past an unaccounted-for mutation.

use super::super::snapshot_entry::{read_verified_head, SnapshotStream, VerifiedSnapshot};
use super::super::Ctx;
use crate::log_sync::relay::{CallError, LogReadError, RelayClient, StreamHead, BEHIND_THE_TRIM};
use crate::log_sync::stream_reader::StreamReader;

pub(in crate::log_sync::personal) enum Probe {
    Current,
    TimedOut,
    Behind(Gap),
}

pub(super) enum ReadFailure {
    Other(CallError),
    Missing(Gap),
}

impl From<String> for ReadFailure {
    fn from(message: String) -> Self {
        Self::Other(message.into())
    }
}

impl From<&str> for ReadFailure {
    fn from(message: &str) -> Self {
        Self::Other(message.into())
    }
}

impl From<CallError> for ReadFailure {
    fn from(error: CallError) -> Self {
        Self::Other(error)
    }
}

impl From<crate::log_sync::blob_transfer::BlobFetchError> for ReadFailure {
    fn from(error: crate::log_sync::blob_transfer::BlobFetchError) -> Self {
        Self::Other(error.into())
    }
}

// Local spool and offline replay have no verified remote gap. Only the
// network receiver may convert a missing range into a snapshot request.
impl From<ReadFailure> for String {
    fn from(error: ReadFailure) -> Self {
        match error {
            ReadFailure::Other(error) => error.message,
            ReadFailure::Missing(_) => "a log is missing during local replay".to_owned(),
        }
    }
}

impl From<ReadFailure> for CallError {
    fn from(error: ReadFailure) -> Self {
        match error {
            ReadFailure::Other(error) => error,
            ReadFailure::Missing(_) => Self::text("a log is missing during local replay"),
        }
    }
}

pub(in crate::log_sync::personal) struct Gap {
    writer: String,
    device: String,
    through: u64,
    check_successor_to: Option<u64>,
}

impl Gap {
    pub(super) fn from_read(reader: &StreamReader, error: LogReadError) -> Result<Self, CallError> {
        let Some(next) = reader.next_seq() else {
            return Err(error.into());
        };
        let end = match error {
            LogReadError::Trimmed(_) => None,
            LogReadError::Missing { through, .. } => through,
            LogReadError::Other(message) => return Err(CallError::text(message)),
            LogReadError::Relay(error) => return Err(error),
        };
        Ok(Self {
            writer: reader.writer.clone(),
            device: reader.device.clone(),
            through: end.unwrap_or(next).max(next),
            check_successor_to: reader.listed_head().filter(|_| end.is_none()),
        })
    }

    /// The publisher can advance the snapshot while this turn reads the log.
    pub(super) async fn require_snapshot(
        &self,
        ctx: &Ctx<'_>,
        client: &RelayClient,
    ) -> Result<(), String> {
        self.lookup(&SnapshotStream::from_ctx(ctx), client)
            .await
            .map(|_| ())
    }

    /// A trim can commit before its covering snapshot appears in discovery.
    /// If the direct view cannot bridge the gap, consult the relay once and
    /// repeat all verification against that single authoritative listing.
    pub(in crate::log_sync::personal) async fn lookup(
        &self,
        stream: &SnapshotStream<'_>,
        client: &RelayClient,
    ) -> Result<(Vec<StreamHead>, VerifiedSnapshot), String> {
        let streams = client.all_streams(stream.database_id).await?;
        match self.discover(stream, client, &streams).await {
            Ok(snapshot) => Ok((streams, snapshot)),
            Err(_) if client.has_discovery(stream.database_id) => {
                let fresh = client.authoritative_streams(stream.database_id).await?;
                let snapshot = self.discover(stream, client, &fresh).await?;
                Ok((fresh, snapshot))
            }
            Err(error) => Err(error),
        }
    }

    /// Startup installs this exact verified entry. Never reselect by a moving head.
    async fn discover(
        &self,
        stream: &SnapshotStream<'_>,
        client: &RelayClient,
        streams: &[StreamHead],
    ) -> Result<VerifiedSnapshot, String> {
        let snapshot = read_verified_head(stream, client, streams)
            .await
            .map_err(|error| {
                if error.contains(BEHIND_THE_TRIM) {
                    "the snapshot changed during discovery, retry the stream".to_owned()
                } else {
                    error
                }
            })?
            .ok_or("the relay has a gap and no snapshot of this database")?;
        let covered = snapshot
            .body
            .through
            .iter()
            .find_map(|at| {
                let id = at.stream_id(stream.signer);
                (id.signer.to_hex() == self.writer && id.stream.to_hex() == self.device)
                    .then_some(at.seq)
            })
            .unwrap_or(0);
        if covered < self.through {
            return Err(format!(
                "missing entry through {} on stream {}:{}. The latest snapshot covers only through {covered}",
                self.through, self.writer, self.device
            ));
        }
        // A refusal without a segment range might be in the middle of a
        // missing segment. Confirm the first uncovered item is readable.
        if let Some(head) = self.check_successor_to.filter(|&head| head > covered) {
            let mut tail = StreamReader::new(&self.writer, &self.device, covered + 1, Some(head));
            tail.fill_page(stream.database_id, client, 1)
                .await
                .map_err(|error| match error {
                    LogReadError::Other(message) => message,
                    LogReadError::Relay(error) => error.message,
                    _ => "the first log after the snapshot is still missing".to_owned(),
                })?;
        }
        Ok(snapshot)
    }

    pub(super) fn position(&self) -> (String, u64) {
        (format!("{}:{}", self.writer, self.device), self.through)
    }

    pub(super) fn behind(&self) -> String {
        format!(
            "{BEHIND_THE_TRIM}: the signed snapshot covers the missing log on stream {}:{} through {}",
            self.writer, self.device, self.through
        )
    }
}

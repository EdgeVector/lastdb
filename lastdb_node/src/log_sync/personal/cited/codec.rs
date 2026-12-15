//! Exhaustive disk codecs mapping `cited::{Mine, Stub}` to and from
//! `disk_format::dto_store_replay::{ShareMineRow, ShareStubRow}`, and the owner's device heads
//! to and from `disk_format::dto_share::ShareHeadRow`.

use disk_format::dto_share::ShareHeadRow;
use disk_format::dto_store_replay::{ShareMineRow, ShareStubRow};
use mutation_log::{DeviceHead, EntryId, NodeKey, StreamId};

use super::{Mine, Stub};

impl Mine {
    pub(super) fn to_disk(&self) -> ShareMineRow {
        let Self {
            seq,
            entry_id,
            body_sha256,
        } = self;
        ShareMineRow {
            writer_seq: *seq,
            entry_hash: entry_id.to_hex(),
            body_sha256: body_sha256.clone(),
        }
    }

    pub(super) fn from_disk(row: ShareMineRow) -> Result<Self, String> {
        let ShareMineRow {
            writer_seq,
            entry_hash,
            body_sha256,
        } = row;
        Ok(Self {
            seq: writer_seq,
            entry_id: EntryId::from_hex(&entry_hash)
                .map_err(|_| "a proposal row is not valid".to_owned())?,
            body_sha256,
        })
    }
}

impl Stub {
    pub(super) fn to_disk(&self) -> Result<ShareStubRow, String> {
        let Self {
            time,
            signer,
            stream,
            owner,
            grant,
            proposal,
            seq,
            grant_time,
        } = self;
        Ok(ShareStubRow {
            lamport: *time,
            node_key: signer.to_hex(),
            device_id: stream.to_hex(),
            publisher: *owner,
            grant: grant
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|_| "cannot encode a cited row".to_owned())?,
            proposal: *proposal,
            writer_seq: *seq,
            authored_at_ms: *grant_time,
        })
    }

    pub(super) fn from_disk(row: ShareStubRow) -> Result<Self, String> {
        let bad = || "a cited row of this database is not valid".to_owned();
        let ShareStubRow {
            lamport,
            node_key,
            device_id,
            publisher,
            grant,
            proposal,
            writer_seq,
            authored_at_ms,
        } = row;
        Ok(Self {
            time: lamport,
            signer: NodeKey::from_hex(&node_key).map_err(|_| bad())?,
            stream: StreamId::from_hex(&device_id).map_err(|_| bad())?,
            owner: publisher,
            grant: grant
                .map(serde_json::from_value)
                .transpose()
                .map_err(|_| bad())?,
            proposal,
            seq: writer_seq,
            grant_time: authored_at_ms,
        })
    }
}

pub(super) fn heads_to_disk(heads: &[DeviceHead]) -> Vec<ShareHeadRow> {
    let row = |head: &DeviceHead| ShareHeadRow {
        device_id: head.stream.to_hex(),
        writer_seq: head.seq,
        entry_hash: head.entry_id.to_hex(),
    };
    heads.iter().map(row).collect()
}

pub(super) fn heads_from_disk(rows: Vec<ShareHeadRow>) -> Result<Vec<DeviceHead>, String> {
    let bad = |_| "the heads row is not valid".to_owned();
    let head = |row: ShareHeadRow| -> Result<DeviceHead, String> {
        Ok(DeviceHead {
            stream: StreamId::from_hex(&row.device_id).map_err(bad)?,
            seq: row.writer_seq,
            entry_id: EntryId::from_hex(&row.entry_hash).map_err(bad)?,
        })
    };
    rows.into_iter().map(head).collect()
}

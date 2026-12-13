//! Exhaustive disk codecs mapping `cited::{Mine, Stub}` to and from
//! `disk_format::dto_store_replay::{ShareMineRow, ShareStubRow}`, and the owner's relay list
//! and device heads to and from `disk_format::dto_share::{ShareRelayRow, ShareHeadRow}`.

use disk_format::dto_share::{ShareHeadRow, ShareRelayRow};
use disk_format::dto_store_replay::{ShareMineRow, ShareStubRow};
use mutation_log::{DeviceHead, DeviceId, EntryHash, NodeKey, RelayUrl};

use super::{Mine, Stub};

impl Mine {
    pub(super) fn to_disk(&self) -> ShareMineRow {
        let Self {
            writer_seq,
            entry_hash,
            body_sha256,
        } = self;
        ShareMineRow {
            writer_seq: *writer_seq,
            entry_hash: entry_hash.to_hex(),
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
            writer_seq,
            entry_hash: EntryHash::from_hex(&entry_hash)
                .map_err(|_| "a proposal row is not valid".to_owned())?,
            body_sha256,
        })
    }
}

impl Stub {
    pub(super) fn to_disk(&self) -> Result<ShareStubRow, String> {
        let Self {
            lamport,
            node_key,
            device_id,
            publisher,
            grant,
            proposal,
            writer_seq,
            authored_at_ms,
        } = self;
        Ok(ShareStubRow {
            lamport: *lamport,
            node_key: node_key.to_hex(),
            device_id: device_id.to_hex(),
            publisher: *publisher,
            grant: grant
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|_| "cannot encode a cited row".to_owned())?,
            proposal: proposal
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|_| "cannot encode a cited row".to_owned())?,
            writer_seq: *writer_seq,
            authored_at_ms: *authored_at_ms,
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
            lamport,
            node_key: NodeKey::from_hex(&node_key).map_err(|_| bad())?,
            device_id: DeviceId::from_hex(&device_id).map_err(|_| bad())?,
            publisher,
            grant: grant
                .map(serde_json::from_value)
                .transpose()
                .map_err(|_| bad())?,
            proposal: proposal
                .map(serde_json::from_value)
                .transpose()
                .map_err(|_| bad())?,
            writer_seq,
            authored_at_ms,
        })
    }
}

pub(super) fn relays_to_disk(relays: &[RelayUrl]) -> Vec<ShareRelayRow> {
    let row = |relay: &RelayUrl| ShareRelayRow {
        url: relay.url.clone(),
    };
    relays.iter().map(row).collect()
}

pub(super) fn relays_from_disk(rows: Vec<ShareRelayRow>) -> Vec<RelayUrl> {
    rows.into_iter()
        .map(|row| RelayUrl { url: row.url })
        .collect()
}

pub(super) fn heads_to_disk(heads: &[DeviceHead]) -> Vec<ShareHeadRow> {
    let row = |head: &DeviceHead| ShareHeadRow {
        device_id: head.device_id.to_hex(),
        writer_seq: head.writer_seq,
        entry_hash: head.entry_hash.to_hex(),
    };
    heads.iter().map(row).collect()
}

pub(super) fn heads_from_disk(rows: Vec<ShareHeadRow>) -> Result<Vec<DeviceHead>, String> {
    let bad = |_| "the heads row is not valid".to_owned();
    let head = |row: ShareHeadRow| -> Result<DeviceHead, String> {
        Ok(DeviceHead {
            device_id: DeviceId::from_hex(&row.device_id).map_err(bad)?,
            writer_seq: row.writer_seq,
            entry_hash: EntryHash::from_hex(&row.entry_hash).map_err(bad)?,
        })
    };
    rows.into_iter().map(head).collect()
}

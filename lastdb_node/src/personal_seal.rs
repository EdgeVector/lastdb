//! Position-bound sealing and opening for signed-log payloads.
//!
//! Every database (`Sealer::for_read_key`) uses [`Sealer`] so the relay learns
//! nothing about record contents or schema definitions. Every payload is sealed
//! with the database read key before the entry is signed — the accepted body of
//! a data entry and any record file blob — with the Unified encryption wrapper
//! ([`fold_db::crypto::unified::seal`]): `0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)`
//! with a fresh random nonce.
//!
//! The seal is bound to `database ‖ signer ‖ stream ‖ seq`
//! ([`fold_db::crypto::unified::log_seal_bound`]), so a ciphertext moved to another
//! position, stream, or database does not open.

use fold_db::crypto::unified::{log_seal_bound, open, seal};
use mutation_log::{DatabaseId, EntryHeader, NodeKey, SealOpener, StreamId};
use zeroize::Zeroizing;

/// The key and database that seal and open payloads.
#[derive(Clone)]
pub(crate) struct Sealer {
    key: Zeroizing<[u8; 32]>,
    database: DatabaseId,
}

impl Sealer {
    /// A sealer for a database that already has its shared read key.
    pub(crate) fn for_read_key(database: DatabaseId, key: Zeroizing<[u8; 32]>) -> Self {
        Self { key, database }
    }

    /// Seal `plain` for the entry that this node will sign at this position.
    pub(crate) fn seal(
        &self,
        node_key: NodeKey,
        device_id: StreamId,
        writer_seq: u64,
        plain: &[u8],
    ) -> Result<Vec<u8>, String> {
        let aad = self.bound_data(&node_key, &device_id, writer_seq);
        seal(&self.key, &aad, plain).map_err(|e| e.to_string())
    }

    fn bound_data(&self, node_key: &NodeKey, device_id: &StreamId, writer_seq: u64) -> Vec<u8> {
        log_seal_bound(
            self.database.as_bytes(),
            node_key.as_bytes(),
            device_id.as_bytes(),
            writer_seq,
        )
    }
}

impl std::fmt::Debug for Sealer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Sealer")
    }
}

impl SealOpener for Sealer {
    fn open(&self, header: &EntryHeader, sealed: &[u8]) -> Option<Vec<u8>> {
        let aad = self.bound_data(&header.node_key, &header.device_id, header.writer_seq);
        open(&self.key, &aad, sealed).ok()
    }
}

//! Seal a member's proposal so that only the owner of the shared database can open it.
//!
//! A proposal is moderated: no other member may read it before the owner decides.
//! The shared read key cannot give that, because every member holds it. So a member
//! seals a proposal to the owner's node key instead, with the seal to a key of the
//! unified protocol ([`fold_db::crypto::unified::seal_to_key`]).
//!
//! Every member already knows the owner key from the creation entry, so nothing new
//! is published. The seal is bound to the position of the entry, as every other
//! sealed payload is ([`fold_db::crypto::unified::log_seal_bound`]). Every device of
//! the owner holds the node key, so every device of the owner can open it, and no
//! member can.
//!
//! The body of a proposal entry is `one_time_public(32) ‖ sealed`. The namespace of
//! the record travels inside the sealed bytes, packed by [`pack_hiding_namespace`].

use app_identity_crypto::SigningKey;
use fold_db::crypto::unified::{log_seal_bound, open_to_key, seal_to_key};
use mutation_log::{
    decode_record_payload, encode_record_payload, pack_hiding_namespace, unpack_hiding_namespace,
    DataBody, DatabaseId, NodeKey, RecordPayload, SignedEntry, StreamId, StreamKind,
};
use zeroize::Zeroizing;

/// Where a proposal is signed: the database, the owner it is sealed to, and the
/// position of the entry on the member's stream.
pub(crate) struct ProposalSlot {
    pub(crate) database: DatabaseId,
    pub(crate) owner: NodeKey,
    pub(crate) node_key: NodeKey,
    pub(crate) device_id: StreamId,
    pub(crate) writer_seq: u64,
}

/// The body of a proposal entry for a record of `namespace`, sealed so that only the
/// owner can open it.
pub(crate) fn seal_proposal(
    slot: &ProposalSlot,
    namespace: &str,
    record_key: &str,
    value: &[u8],
) -> Result<DataBody, String> {
    let plain = Zeroizing::new(
        pack_hiding_namespace(namespace, &encode_record_payload(record_key, value))
            .map_err(std::borrow::ToOwned::to_owned)?,
    );
    let bound = log_seal_bound(
        slot.database.as_bytes(),
        slot.node_key.as_bytes(),
        slot.device_id.as_bytes(),
        slot.writer_seq,
    );
    let payload =
        seal_to_key(slot.owner.as_bytes(), &bound, &plain).map_err(|error| error.to_string())?;
    Ok(DataBody {
        stream: StreamKind::Proposal,
        payload,
        file: None,
        incorporated_from: None,
    })
}

/// Opens proposals on a device of the owner.
pub(crate) struct OwnerOpener {
    owner: SigningKey,
    database: DatabaseId,
}

impl OwnerOpener {
    /// The opener of `database_id` for the owner whose node key is `signing_key`.
    pub(crate) fn new(signing_key: &SigningKey, database_id: &str) -> Result<Self, String> {
        Ok(Self {
            owner: signing_key.clone(),
            database: DatabaseId::from_hex(database_id)
                .map_err(|_| "database id is not hex32".to_owned())?,
        })
    }

    /// The namespace and record payload of a proposal, or `None` when it was not
    /// sealed to this owner at its position. A proposal sealed with the shared read
    /// key does not open here, so the owner declines it.
    pub(crate) fn decode(&self, entry: &SignedEntry) -> Option<(String, RecordPayload)> {
        let SignedEntry::Data { header, body } = entry else {
            return None;
        };
        if body.stream != StreamKind::Proposal {
            return None;
        }
        let bound = log_seal_bound(
            self.database.as_bytes(),
            header.node_key.as_bytes(),
            header.device_id.as_bytes(),
            header.writer_seq,
        );
        let plain = Zeroizing::new(open_to_key(&self.owner, &bound, &body.payload).ok()?);
        let (namespace, payload) = unpack_hiding_namespace(&plain)?;
        let decoded = decode_record_payload(&payload).ok()?;
        Some((namespace, decoded))
    }
}

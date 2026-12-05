//! Connection binding and bounded peer messages. No transport or activation.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::auth::verifying_node_key;
use crate::{
    entry_lane, ContractError, FileIdentity, Hex32, Lane, NodeKey, Position, Scope, Signed,
    SignedEntry, StatementBody, StreamRef, MAX_GRANT_PROOFS, MAX_PAGE_ITEMS, U64,
};

/// Largest decoded file chunk carried by one bounded control frame.
pub const MAX_FILE_CHUNK_BYTES: usize = 256 * 1024;

/// Identity observed on an authenticated encrypted transport connection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerIdentity {
    /// LastDB node key; multiple devices may share an owner's node key.
    pub node_key: NodeKey,
    /// Ordinary physical-device identity, bound by the LastDB signature.
    pub device_id: crate::DeviceId,
    /// SHA-256 of the transport's authenticated public-key encoding.
    pub transport_key_hash: Hex32,
}

impl PeerIdentity {
    fn check(&self) -> Result<(), ContractError> {
        verifying_node_key(self.node_key)?;
        if self.device_id == Hex32::ZERO || self.transport_key_hash == Hex32::ZERO {
            return Err(ContractError::Invalid("peer.transport_key_hash"));
        }
        Ok(())
    }
}

/// Both endpoints sign this identical, role-ordered connection transcript.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerBinding {
    /// Deployment identity, independent of any database on this connection.
    pub service_id: Hex32,
    /// Initiator identity matched to the observed transport.
    pub initiator: PeerIdentity,
    /// Responder identity matched to the observed transport.
    pub responder: PeerIdentity,
    /// Initiator's fresh unpredictable challenge.
    pub initiator_challenge: Hex32,
    /// Responder's fresh unpredictable challenge.
    pub responder_challenge: Hex32,
    /// Explicit selected protocol; version 1 has no silent downgrade.
    pub selected_protocol: u16,
}

impl StatementBody for PeerBinding {
    const DOMAIN: &'static str = "lastdb-r2-peer-bind-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.initiator.check()?;
        self.responder.check()?;
        if self.selected_protocol != 1 {
            return Err(ContractError::Version);
        }
        if self.service_id == Hex32::ZERO
            || self.initiator_challenge == Hex32::ZERO
            || self.responder_challenge == Hex32::ZERO
            || self.initiator_challenge == self.responder_challenge
        {
            return Err(ContractError::Invalid("peer.challenge"));
        }
        Ok(())
    }
}

impl PeerBinding {
    /// Derive one session id shared by the two differently signed envelopes.
    pub fn session_id(&self) -> Result<Hex32, ContractError> {
        self.check()?;
        let value = serde_json::to_value(self).map_err(|_| ContractError::Encoding)?;
        let canonical =
            app_identity_crypto::canonicalize(&value).map_err(|_| ContractError::Encoding)?;
        let mut digest = Sha256::new();
        digest.update(b"lastdb-r2-peer-session-v1\0");
        digest.update(canonical);
        Ok(Hex32::from_bytes(digest.finalize().into()))
    }
}

/// Verify both signatures against the transcript built from this connection.
///
/// The caller must consume its outstanding challenges and match both transport
/// key hashes to the actual connection before accepting the returned session id.
pub fn bind_peer_session(
    expected: &PeerBinding,
    initiator: &Signed<PeerBinding>,
    responder: &Signed<PeerBinding>,
) -> Result<Hex32, ContractError> {
    if initiator.body != *expected || responder.body != *expected {
        return Err(ContractError::Invalid("peer.transcript"));
    }
    initiator.verify(&verifying_node_key(expected.initiator.node_key)?)?;
    responder.verify(&verifying_node_key(expected.responder.node_key)?)?;
    expected.session_id()
}

/// Bind one database's authorization exchange to a connection and subject key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionAuthorization {
    /// Explicit database/account/epoch; no connection-wide implicit database.
    pub scope: Scope,
    /// Session established by the two peer-binding signatures.
    pub session_id: Hex32,
    /// Node proving eligibility; must match the authenticated endpoint.
    pub subject_node_key: NodeKey,
    /// Ordered unique hashes of locator-free grant attestations supplied aside.
    pub grant_attestation_hashes: Vec<Hex32>,
}

impl StatementBody for SessionAuthorization {
    const DOMAIN: &'static str = "lastdb-r2-session-authorization-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        verifying_node_key(self.subject_node_key)?;
        if self.session_id == Hex32::ZERO
            || self.grant_attestation_hashes.len() > MAX_GRANT_PROOFS
            || !self
                .grant_attestation_hashes
                .windows(2)
                .all(|pair| pair[0] < pair[1])
        {
            return Err(ContractError::Invalid("peer.authorization"));
        }
        Ok(())
    }
}

/// Verify session/subject bindings and the exact grant attestations supplied aside.
///
/// This authenticates the exchange, not present permission: the sender still
/// calls the recipient gate immediately before each disclosure.
pub fn verify_session_authorization(
    expected_scope: &Scope,
    expected_session: Hex32,
    expected_subject: NodeKey,
    authorization: &Signed<SessionAuthorization>,
    proofs: &[crate::auth::AuthorizationProof],
) -> Result<(), ContractError> {
    authorization.verify(&verifying_node_key(expected_subject)?)?;
    let body = &authorization.body;
    if body.scope != *expected_scope
        || body.session_id != expected_session
        || body.subject_node_key != expected_subject
        || proofs.len() > MAX_GRANT_PROOFS
    {
        return Err(ContractError::Invalid("peer.authorization.binding"));
    }
    let mut hashes = proofs
        .iter()
        .map(|proof| proof.publication.digest())
        .collect::<Result<Vec<_>, _>>()?;
    hashes.sort();
    if hashes != body.grant_attestation_hashes {
        return Err(ContractError::Invalid("peer.authorization.proofs"));
    }
    Ok(())
}

/// Version 1 permanently assigns one canonical device chain to one lane.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LaneBinding {
    /// Canonical stream identity and its permanent transport lane.
    pub stream: StreamRef,
}

impl LaneBinding {
    /// Reject mixed direct/proposal device chains rather than rewriting history.
    pub fn check_entry(&self, entry: &SignedEntry) -> Result<(), ContractError> {
        self.stream.check()?;
        let header = entry.header();
        let lane = entry_lane(entry);
        if header.database_id != self.stream.database_id
            || header.node_key != self.stream.node_key
            || header.device_id != self.stream.device_id
            || lane != self.stream.lane
        {
            return Err(ContractError::Invalid("peer.lane_binding"));
        }
        Ok(())
    }
}

/// Availability hint for one already published immutable log file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HaveLog {
    /// Namespace in which the logical object ids are resolved.
    pub scope: Scope,
    /// Exact published file identity, never a candidate range.
    pub file: FileIdentity,
    /// Digest of the ExeMem-signed publication statement.
    pub publication_hash: Hex32,
}

impl HaveLog {
    /// Check shape and database isolation; publication verification is separate.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.file.check()?;
        if self.file.stream.database_id != self.scope.database_id
            || self.publication_hash == Hex32::ZERO
        {
            return Err(ContractError::Invalid("peer.have_log.scope"));
        }
        Ok(())
    }
}

/// One bounded page of contiguous published positions, never local-only heads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadsPage {
    /// Account/database/epoch whose inventory is being disclosed.
    pub scope: Scope,
    /// One stored-log inventory per page, with independent coverage and retention.
    pub lane: Lane,
    /// Distinct stream positions in ascending stream order.
    pub positions: Vec<Position>,
    /// Nonempty continuation token only when more inventory remains.
    pub next: Option<String>,
}

impl HeadsPage {
    /// Validate page bounds and reject duplicate stream identities.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        if self.positions.len() > MAX_PAGE_ITEMS
            || self
                .next
                .as_ref()
                .is_some_and(|next| next.is_empty() || next.len() > 1024)
        {
            return Err(ContractError::Invalid("peer.heads.page"));
        }
        if !self
            .positions
            .windows(2)
            .all(|pair| pair[0].stream < pair[1].stream)
        {
            return Err(ContractError::Invalid("peer.heads.stream_order"));
        }
        for position in &self.positions {
            position.check()?;
            if position.stream.database_id != self.scope.database_id
                || position.stream.lane != self.lane
            {
                return Err(ContractError::Invalid("peer.heads.scope"));
            }
        }
        Ok(())
    }
}

/// Request a published file by permanent logical identity, never an arbitrary URL.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WantFile {
    /// Authorized namespace, checked independently on every response.
    pub scope: Scope,
    /// Published log whose exact bytes are requested.
    pub file: FileIdentity,
    /// Matching publication proof digest.
    pub publication_hash: Hex32,
    /// Offset for a bounded response or resumed transfer.
    pub offset: U64,
    /// Maximum requested bytes; the responder may return fewer.
    pub max_bytes: U64,
}

impl WantFile {
    /// Validate an exact bounded file request; current access is still required.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.file.check()?;
        if self.file.stream.database_id != self.scope.database_id
            || self.publication_hash == Hex32::ZERO
            || self.offset.get() >= self.file.bytes.get()
            || self.max_bytes.get() == 0
            || self.max_bytes.get() > MAX_FILE_CHUNK_BYTES as u64
        {
            return Err(ContractError::Invalid("peer.want_file"));
        }
        Ok(())
    }
}

/// Exact bytes of a published file returned over the authenticated connection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileChunk {
    /// Namespace independently authorized for this bounded response.
    pub scope: Scope,
    /// Exact published file; verify its full digest after reassembly.
    pub file: FileIdentity,
    /// Matching publication statement digest, not an arbitrary object URL.
    pub publication_hash: Hex32,
    /// Byte offset at which this chunk begins.
    pub offset: U64,
    /// Unpadded base64url of at most [`MAX_FILE_CHUNK_BYTES`] original bytes.
    pub data_b64: String,
}

impl FileChunk {
    /// Validate chunk bounds and return the canonical decoded bytes.
    pub fn decode(&self) -> Result<Vec<u8>, ContractError> {
        self.scope.check()?;
        self.file.check()?;
        if self.file.stream.database_id != self.scope.database_id
            || self.publication_hash == Hex32::ZERO
            || self.data_b64.len() > MAX_FILE_CHUNK_BYTES.div_ceil(3) * 4
        {
            return Err(ContractError::Invalid("peer.file_chunk"));
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(&self.data_b64)
            .map_err(|_| ContractError::Invalid("peer.file_chunk.data_b64"))?;
        if bytes.is_empty()
            || bytes.len() > MAX_FILE_CHUNK_BYTES
            || URL_SAFE_NO_PAD.encode(&bytes) != self.data_b64
            || self
                .offset
                .get()
                .checked_add(bytes.len() as u64)
                .is_none_or(|end| end > self.file.bytes.get())
        {
            return Err(ContractError::Invalid("peer.file_chunk.range"));
        }
        Ok(bytes)
    }
}

/// A cache miss is not proof that the stream or database has no data.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gap {
    /// Requested namespace, still protected by current recipient access.
    pub scope: Scope,
    /// File unavailable in this cache; use protected R2 inventory or checkpoint.
    pub file: FileIdentity,
}

impl Gap {
    /// Validate the missing file's database binding.
    pub fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        self.file.check()?;
        if self.file.stream.database_id != self.scope.database_id {
            return Err(ContractError::Invalid("peer.gap.scope"));
        }
        Ok(())
    }
}

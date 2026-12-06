//! Acceptance checks for an opened invite or deliver object.

use crate::invite::{invite_possession_proof, InviteJoin, InviteRequest};
use crate::object::{require_fresh, require_placed};
use crate::{
    ContractError, DeliverBody, Hex32, NodeKey, ObjectAddress, ObjectHeader, ObjectKind, Secret,
    Signed, StatementBody,
};

/// What the owner already knows when it opens an invite request.
pub struct InviteRequestRead {
    /// Request address derived from the invite secret.
    pub address: ObjectAddress,
    /// Owner key in the token. The proof must name this key.
    pub owner: NodeKey,
    /// Invite secret from the token. It is not in the request.
    pub secret: Secret,
    /// `issued_at_ms` of the object already accepted at this address, if any.
    pub prior_issued_at_ms: Option<u64>,
}

/// A request whose signature and proof match this invite.
pub struct AcceptedInviteRequest {
    /// Joiner node key. The grant is signed for this key only.
    pub joiner: NodeKey,
    /// SHA-256 of the joiner key.
    pub fingerprint: Hex32,
    /// Name from the request.
    pub display_name: String,
    /// Header issue time.
    pub issued_at_ms: u64,
}

/// What the joiner already knows when it opens the owner's response.
pub struct InviteJoinRead {
    /// Response address derived from the invite secret.
    pub address: ObjectAddress,
    /// Owner key in the token.
    pub owner: NodeKey,
    /// This node's key. The join must name it.
    pub joiner: NodeKey,
    /// `issued_at_ms` of the object already accepted at this address, if any.
    pub prior_issued_at_ms: Option<u64>,
}

/// A join whose signer is the owner in the token.
pub struct AcceptedInviteJoin {
    /// Owner node key.
    pub owner: NodeKey,
    /// Header issue time.
    pub issued_at_ms: u64,
    /// Opened join material.
    pub body: InviteJoin,
}

/// What a deliver reader already knows from the link.
pub struct DeliverRead {
    /// Address the bytes were read from.
    pub address: ObjectAddress,
    /// Publisher named by the link.
    pub publisher: NodeKey,
    /// `issued_at_ms` of the object already accepted at this address, if any.
    pub prior_issued_at_ms: Option<u64>,
}

/// A deliver object whose signature matches the link.
pub struct AcceptedDeliver {
    /// Publisher node key.
    pub publisher: NodeKey,
    /// Header issue time.
    pub issued_at_ms: u64,
    /// Opened body.
    pub body: DeliverBody,
}

/// Check an opened invite request against the header and the token's secret.
pub fn accept_invite_request(
    header: &ObjectHeader,
    opened: &[u8],
    read: &InviteRequestRead,
) -> Result<AcceptedInviteRequest, ContractError> {
    let request =
        opened_signed::<InviteRequest>(header, opened, ObjectKind::Mailbox, read.address)?;
    require_fresh(header.issued_at_ms.get(), read.prior_issued_at_ms)?;
    let proof = invite_possession_proof(&read.secret, request.signer, read.owner, &read.address);
    if request.body.proof.as_bytes() != &proof {
        return Err(ContractError::Invalid("invite.proof"));
    }
    Ok(AcceptedInviteRequest {
        joiner: request.signer,
        fingerprint: request.fingerprint(),
        display_name: request.body.display_name,
        issued_at_ms: header.issued_at_ms.get(),
    })
}

/// Check an opened join against the header and the owner key in the token.
pub fn accept_invite_join(
    header: &ObjectHeader,
    opened: &[u8],
    read: &InviteJoinRead,
) -> Result<AcceptedInviteJoin, ContractError> {
    let join = opened_signed::<InviteJoin>(header, opened, ObjectKind::Mailbox, read.address)?;
    require_fresh(header.issued_at_ms.get(), read.prior_issued_at_ms)?;
    if join.signer != read.owner || join.body.joiner != read.joiner {
        return Err(ContractError::Invalid("invite.join.signer"));
    }
    Ok(AcceptedInviteJoin {
        owner: join.signer,
        issued_at_ms: header.issued_at_ms.get(),
        body: join.body,
    })
}

/// Check an opened deliver plaintext against the header and the link's publisher.
pub fn accept_deliver(
    header: &ObjectHeader,
    opened: &[u8],
    read: &DeliverRead,
) -> Result<AcceptedDeliver, ContractError> {
    let body =
        opened_signed::<DeliverBody>(header, opened, ObjectKind::DeliverObject, read.address)?;
    require_fresh(header.issued_at_ms.get(), read.prior_issued_at_ms)?;
    if body.signer != read.publisher {
        return Err(ContractError::Invalid("deliver.publisher"));
    }
    Ok(AcceptedDeliver {
        publisher: body.signer,
        issued_at_ms: header.issued_at_ms.get(),
        body: body.body,
    })
}

fn opened_signed<T: StatementBody + serde::de::DeserializeOwned>(
    header: &ObjectHeader,
    opened: &[u8],
    kind: ObjectKind,
    address: ObjectAddress,
) -> Result<Signed<T>, ContractError> {
    require_placed(header, kind, address)?;
    if opened.len() > kind.max_bytes() {
        return Err(ContractError::Invalid("object.plaintext"));
    }
    let signed: Signed<T> =
        serde_json::from_slice(opened).map_err(|_| ContractError::Invalid("object.plaintext"))?;
    if signed.canonical_bytes()? != opened {
        return Err(ContractError::Invalid("object.plaintext"));
    }
    signed.verify()?;
    Ok(signed)
}

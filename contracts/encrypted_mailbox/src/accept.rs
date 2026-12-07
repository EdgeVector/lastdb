//! Acceptance checks for an opened invite or deliver object.

use subtle::ConstantTimeEq as _;

use crate::invite::{
    check_grant_end, check_invite_end, invite_possession_proof, InviteJoin, InviteRequest,
};
use crate::object::{require_fresh, require_placed};
use crate::signed::max_plaintext_bytes;
use crate::{
    ContractError, DatabaseId, DeliverBody, Hex32, NodeKey, ObjectAddress, ObjectBody,
    ObjectHeader, Role, Secret, Signed,
};

/// What the owner already knows when it opens an invite request.
pub struct InviteRequestRead {
    /// Request address derived from the invite secret.
    pub address: ObjectAddress,
    /// Owner key in the token. The proof must name this key.
    pub owner: NodeKey,
    /// Invite secret from the token. It is not in the request.
    pub secret: Secret,
    /// Token `issued_at_ms`.
    pub token_issued_at_ms: u64,
    /// Exclusive token end `ends_at_ms`.
    pub token_ends_at_ms: u64,
    /// Caller's current time, milliseconds since the epoch.
    pub now_ms: u64,
    /// `issued_at_ms` of the object already accepted at this address, if any.
    pub prior_issued_at_ms: Option<u64>,
}

/// A request whose signature and proof match this invite.
pub struct AcceptedInviteRequest {
    /// Joiner node key. The grant is signed for this key only.
    pub joiner: NodeKey,
    /// Joiner X25519 public key. The owner seals the response to this key.
    pub encryption_key: Hex32,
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
    /// Database named by the token. The join must match it.
    pub database_id: DatabaseId,
    /// Role named by the token. The join must match it.
    pub role: Role,
    /// Token `issued_at_ms`.
    pub token_issued_at_ms: u64,
    /// Exclusive token end `ends_at_ms`.
    pub token_ends_at_ms: u64,
    /// Caller's current time, milliseconds since the epoch.
    pub now_ms: u64,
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

/// Check an opened invite request against the header, token window, and token secret.
pub fn accept_invite_request(
    header: &ObjectHeader,
    opened: &[u8],
    read: &InviteRequestRead,
) -> Result<AcceptedInviteRequest, ContractError> {
    check_invite_window(read.token_issued_at_ms, read.token_ends_at_ms, read.now_ms)?;
    let request = opened_signed::<InviteRequest>(header, opened, read.address)?;
    if request.signer == read.owner {
        return Err(ContractError::Invalid("invite.request.signer"));
    }
    if header.issued_at_ms.get() >= read.token_ends_at_ms {
        return Err(ContractError::Invalid("invite.expired"));
    }
    require_fresh(header.issued_at_ms.get(), read.prior_issued_at_ms)?;
    let proof = invite_possession_proof(
        &read.secret,
        request.signer,
        request.body.encryption_key,
        read.owner,
        &read.address,
    );
    if !bool::from(
        request
            .body
            .proof
            .as_bytes()
            .as_slice()
            .ct_eq(proof.as_slice()),
    ) {
        return Err(ContractError::Invalid("invite.proof"));
    }
    Ok(AcceptedInviteRequest {
        joiner: request.signer,
        encryption_key: request.body.encryption_key,
        fingerprint: request.fingerprint(),
        display_name: request.body.display_name,
        issued_at_ms: header.issued_at_ms.get(),
    })
}

/// Check an opened join against the header, token window, scope, and owner key.
pub fn accept_invite_join(
    header: &ObjectHeader,
    opened: &[u8],
    read: &InviteJoinRead,
) -> Result<AcceptedInviteJoin, ContractError> {
    check_invite_window(read.token_issued_at_ms, read.token_ends_at_ms, read.now_ms)?;
    let join = opened_signed::<InviteJoin>(header, opened, read.address)?;
    if header.issued_at_ms.get() >= read.token_ends_at_ms {
        return Err(ContractError::Invalid("invite.expired"));
    }
    require_fresh(header.issued_at_ms.get(), read.prior_issued_at_ms)?;
    if join.signer != read.owner
        || join.body.joiner != read.joiner
        || join.body.joiner == read.owner
    {
        return Err(ContractError::Invalid("invite.join.signer"));
    }
    if join.body.database_id != read.database_id || join.body.role != read.role {
        return Err(ContractError::Invalid("invite.join.scope"));
    }
    check_grant_end(
        read.token_issued_at_ms,
        read.token_ends_at_ms,
        join.body.grant_until_ms.get(),
    )?;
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
    let body = opened_signed::<DeliverBody>(header, opened, read.address)?;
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

fn check_invite_window(
    token_issued_at_ms: u64,
    token_ends_at_ms: u64,
    now_ms: u64,
) -> Result<(), ContractError> {
    check_invite_end(token_issued_at_ms, token_ends_at_ms)?;
    if now_ms == 0 || now_ms >= token_ends_at_ms {
        return Err(ContractError::Invalid("invite.expired"));
    }
    Ok(())
}

fn opened_signed<T: ObjectBody + serde::de::DeserializeOwned>(
    header: &ObjectHeader,
    opened: &[u8],
    address: ObjectAddress,
) -> Result<Signed<T>, ContractError> {
    let header_jcs = require_placed(header, T::KIND, address)?;
    let max_plaintext = max_plaintext_bytes(T::KIND, header_jcs.len());
    if opened.len() > max_plaintext {
        return Err(ContractError::Invalid("object.plaintext"));
    }
    let signed: Signed<T> =
        serde_json::from_slice(opened).map_err(|_| ContractError::Invalid("object.plaintext"))?;
    signed.verify_opened_for_header(&header_jcs, opened, max_plaintext)?;
    Ok(signed)
}

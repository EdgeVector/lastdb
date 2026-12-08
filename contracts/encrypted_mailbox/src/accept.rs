//! Acceptance checks for an opened deliver object.

use crate::object::{require_fresh, require_placed};
use crate::signed::max_plaintext_bytes;
use crate::{ContractError, DeliverBody, NodeKey, ObjectAddress, ObjectBody, ObjectHeader, Signed};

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

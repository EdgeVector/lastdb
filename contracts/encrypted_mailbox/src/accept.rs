//! Acceptance checks for an opened mailbox or deliver object.

use crate::object::{require_fresh, require_placed};
use crate::{
    ContractError, DeliverBody, Hex32, NodeKey, ObjectAddress, ObjectHeader, ObjectKind, Signed,
    StatementBody,
};

/// What the receiver already knows when it opens a mailbox object.
pub struct MailboxRead {
    /// Address the bytes were read from.
    pub address: ObjectAddress,
    /// Signer that holds this secret. `None` while the secret is still unclaimed.
    pub expected_signer: Option<NodeKey>,
    /// `issued_at_ms` of the object already accepted at this address, if any.
    pub prior_issued_at_ms: Option<u64>,
    /// Caller-supplied time. Notes at or before this time are ignored.
    pub now_ms: u64,
}

/// A mailbox object the receiver may show.
pub struct AcceptedMailbox {
    /// Verified sender node key.
    pub signer: NodeKey,
    /// SHA-256 of the sender key.
    pub fingerprint: Hex32,
    /// Header issue time.
    pub issued_at_ms: u64,
    /// Notes that are still inside their lifetime.
    pub notes: Vec<crate::Note>,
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

/// Check an opened mailbox plaintext against the header it was sealed under.
pub fn accept_mailbox(
    header: &ObjectHeader,
    opened: &[u8],
    read: &MailboxRead,
) -> Result<AcceptedMailbox, ContractError> {
    let bundle = opened_signed::<crate::Bundle>(header, opened, ObjectKind::Mailbox, read.address)?;
    require_fresh(header.issued_at_ms.get(), read.prior_issued_at_ms)?;
    if read
        .expected_signer
        .is_some_and(|expected| expected != bundle.signer)
    {
        return Err(ContractError::Invalid("mailbox.signer"));
    }
    let issued = header.issued_at_ms.get();
    let fingerprint = bundle.fingerprint();
    let signer = bundle.signer;
    let mut notes = Vec::new();
    for note in bundle.body.notes {
        note.check_window(issued)?;
        if note.is_live(read.now_ms) {
            notes.push(note);
        }
    }
    Ok(AcceptedMailbox {
        fingerprint,
        signer,
        issued_at_ms: issued,
        notes,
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

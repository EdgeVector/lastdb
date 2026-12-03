//! Who may sign what (AcceptEntry step 6).
//!
//! The owner signs direct data, bundles, and the publisher kinds. A member with
//! a write grant signs direct entries on its own stream. A member with a submit
//! grant signs proposals. A proposal has no effect until the owner incorporates
//! it.

use crate::accept::RejectReason;
use crate::entry::{BundleBody, DataBody, EntryHeader, SignedEntry};
use crate::grant_book::may_propose;
use crate::grants::{AcceptedMeta, GrantState};
use crate::ids::{EntryHash, NodeKey};
use crate::kinds::{Role, StreamKind};

/// Authorize a bundle entry: the publisher's alone.
pub fn authorize_bundle(
    entry: &SignedEntry,
    body: &BundleBody,
    owner: Option<NodeKey>,
) -> Option<RejectReason> {
    if owner != Some(entry.header().node_key) {
        return Some(RejectReason::Unauthorized(
            "only the publisher signs bundle entries",
        ));
    }
    if body.grant_at_device.is_some() || body.grant_at_seq.is_some() {
        return Some(RejectReason::Malformed(
            "publisher bundle must omit grant_at",
        ));
    }
    None
}

/// Authorize a data entry: the owner and write-grant members sign direct
/// entries; a submit grant signs proposals.
pub fn authorize_data<'s>(
    entry: &SignedEntry,
    body: &DataBody,
    owner: Option<NodeKey>,
    lookup: &dyn Fn(&EntryHash) -> Option<&'s AcceptedMeta>,
) -> Option<RejectReason> {
    let h = entry.header();
    if owner == Some(h.node_key) {
        return authorize_publisher_data(h, body, lookup);
    }
    match body.stream {
        StreamKind::Direct => authorize_writer(h, body, lookup),
        StreamKind::Proposal => authorize_proposal(h, body, lookup),
    }
}

fn authorize_publisher_data<'s>(
    h: &EntryHeader,
    body: &DataBody,
    lookup: &dyn Fn(&EntryHash) -> Option<&'s AcceptedMeta>,
) -> Option<RejectReason> {
    if body.stream != StreamKind::Direct {
        return Some(RejectReason::Malformed(
            "publisher data entry must use direct stream",
        ));
    }
    if body.grant_at_device.is_some() || body.grant_at_seq.is_some() {
        return Some(RejectReason::Malformed(
            "publisher data entry must omit grant_at",
        ));
    }
    let Some(inc) = &body.incorporated_from else {
        return None;
    };
    let matched = h
        .seen_heads
        .iter()
        .any(|hash| lookup(hash).is_some_and(|meta| meta.proposal.as_ref() == Some(inc)));
    if matched {
        None
    } else {
        Some(RejectReason::Malformed(
            "incorporated_from must match a cited proposal",
        ))
    }
}

fn authorize_writer<'s>(
    h: &EntryHeader,
    body: &DataBody,
    lookup: &dyn Fn(&EntryHash) -> Option<&'s AcceptedMeta>,
) -> Option<RejectReason> {
    if body.grant_at_device.is_some()
        || body.grant_at_seq.is_some()
        || body.incorporated_from.is_some()
    {
        return Some(RejectReason::Malformed(
            "a member's direct entry only cites its grant",
        ));
    }
    let window = GrantState::fold_window_from_seen(&h.seen_heads, lookup);
    (window.role_at(&h.node_key, h.lamport) != Some(Role::Write)).then_some(
        RejectReason::Unauthorized("a direct entry requires a cited write grant"),
    )
}

fn authorize_proposal<'s>(
    h: &EntryHeader,
    body: &DataBody,
    lookup: &dyn Fn(&EntryHash) -> Option<&'s AcceptedMeta>,
) -> Option<RejectReason> {
    if body.grant_at_device.is_some() || body.grant_at_seq.is_some() {
        return Some(RejectReason::Malformed("proposal must not carry grant_at"));
    }
    if body.incorporated_from.is_some() {
        return Some(RejectReason::Malformed(
            "non-publisher proposal must not carry incorporated_from",
        ));
    }
    // Acceptance into the member's stream depends only on the grants cited in
    // `seen_heads`, keeping `AcceptEntry` causal and order-independent. Whether
    // a proposal changes a record is decided by the publisher against current
    // folded grants.
    let window = GrantState::fold_window_from_seen(&h.seen_heads, |h| lookup(h));
    // The grant must be in force at the proposal's own signed order value.
    if may_propose(window.role_at(&h.node_key, h.lamport)) {
        None
    } else {
        Some(RejectReason::Unauthorized(
            "proposal requires a submit grant",
        ))
    }
}

/// Public (`any`) grants may carry `read` only.
pub fn check_grant(body: &crate::entry::GrantBody) -> Option<RejectReason> {
    if body.grantee == crate::kinds::Grantee::Any && body.role != Role::Read {
        return Some(RejectReason::Malformed("any grant role must be read"));
    }
    None
}

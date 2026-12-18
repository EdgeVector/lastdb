//! Who may sign what (AcceptEntry step 6).
//!
//! The owner signs direct data and the owner kinds. A member with
//! a write grant signs direct entries on its own stream. A member with a submit
//! grant signs proposals. A proposal has no effect until the owner incorporates
//! it.

use crate::accept::RejectReason;
use crate::entry::{DataBody, EntryHeader, SignedEntry};
use crate::grant_book::may_propose;
use crate::grants::{AcceptedMeta, GrantState};
use crate::ids::{EntryId, NodeKey};
use crate::kinds::{Role, StreamKind};

/// Authorize a data entry: the owner and write-grant members sign direct
/// entries; a submit grant signs proposals.
pub fn authorize_data<'s>(
    entry: &SignedEntry,
    body: &DataBody,
    owner: Option<NodeKey>,
    lookup: &dyn Fn(&EntryId) -> Option<&'s AcceptedMeta>,
) -> Option<RejectReason> {
    let h = entry.header();
    if owner == Some(h.signer) {
        return authorize_owner_data(h, body, lookup);
    }
    match body.stream {
        StreamKind::Direct => authorize_writer(h, body, lookup),
        StreamKind::Proposal => authorize_proposal(h, body, lookup),
    }
}

fn authorize_owner_data<'s>(
    h: &EntryHeader,
    body: &DataBody,
    lookup: &dyn Fn(&EntryId) -> Option<&'s AcceptedMeta>,
) -> Option<RejectReason> {
    if body.stream != StreamKind::Direct {
        return Some(RejectReason::Malformed(
            "owner data entry must use direct stream",
        ));
    }
    let Some(accepted) = &body.incorporated_from else {
        return None;
    };
    // The accepted proposal is named by its entry id, and the owner write cites it.
    let matched = h.seen.contains(accepted) && lookup(accepted).is_some_and(|meta| meta.proposal);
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
    lookup: &dyn Fn(&EntryId) -> Option<&'s AcceptedMeta>,
) -> Option<RejectReason> {
    if body.incorporated_from.is_some() {
        return Some(RejectReason::Malformed(
            "a member's direct entry only cites its grant",
        ));
    }
    let window = GrantState::fold_window_from_seen(&h.seen, lookup);
    (window.role_at(&h.signer, h.time_ms) != Some(Role::Write)).then_some(
        RejectReason::Unauthorized("a direct entry requires a cited write grant"),
    )
}

fn authorize_proposal<'s>(
    h: &EntryHeader,
    body: &DataBody,
    lookup: &dyn Fn(&EntryId) -> Option<&'s AcceptedMeta>,
) -> Option<RejectReason> {
    if body.incorporated_from.is_some() {
        return Some(RejectReason::Malformed(
            "non-owner proposal must not carry incorporated_from",
        ));
    }
    // Acceptance into the member's stream depends only on the grants cited in
    // `seen`, keeping `AcceptEntry` causal and order-independent. Whether
    // a proposal changes a record is decided by the owner against current
    // folded grants.
    let window = GrantState::fold_window_from_seen(&h.seen, |h| lookup(h));
    // The grant must be in force at the proposal's own signed order value.
    if may_propose(window.role_at(&h.signer, h.time_ms)) {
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

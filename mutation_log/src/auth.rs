//! Who may sign what (AcceptEntry step 6).
//!
//! Only the publisher signs entries that change a database: direct data,
//! bundles, and the publisher kinds. A member signs proposals. A proposal has
//! no effect until the publisher incorporates it, so a member's grant decides
//! only whether it may propose.

use sha2::{Digest as _, Sha256};

use crate::accept::RejectReason;
use crate::entry::{BundleBody, DataBody, EntryHeader, IncorporatedFrom, LeaseBody, SignedEntry};
use crate::grants::{AcceptedMeta, GrantState};
use crate::ids::{EntryHash, Hex32, NodeKey};
use crate::kinds::{EntryKind, Role, StreamKind};
use crate::wire::decode_signature_b64url;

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

/// Authorize a data entry: a direct entry is the publisher's, or a member's
/// that names a lease covering it; a proposal needs a submit or write grant.
pub fn authorize_data<'s>(
    entry: &SignedEntry,
    body: &DataBody,
    owner: Option<NodeKey>,
    lookup: &dyn Fn(&EntryHash) -> Option<&'s AcceptedMeta>,
    leases_held: bool,
) -> Option<RejectReason> {
    let h = entry.header();
    if owner == Some(h.node_key) {
        return authorize_publisher_data(h, body, lookup);
    }
    match body.stream {
        StreamKind::Direct => authorize_member_direct(h, body, lookup, leases_held),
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
    let matched = h.seen_heads.iter().any(|hash| {
        lookup(hash).is_some_and(|meta| matches_incorporated_proposal(&meta.entry, inc))
    });
    if matched {
        None
    } else {
        Some(RejectReason::Malformed(
            "incorporated_from must match a cited proposal",
        ))
    }
}

fn matches_incorporated_proposal(entry: &SignedEntry, inc: &IncorporatedFrom) -> bool {
    let SignedEntry::Data { header, body } = entry else {
        return false;
    };
    if body.stream != StreamKind::Proposal
        || header.node_key != inc.node_key
        || header.device_id != inc.device_id
        || header.writer_seq != inc.writer_seq
    {
        return false;
    }
    let Ok(sig) = decode_signature_b64url(&header.signature) else {
        return false;
    };
    let digest: [u8; 32] = Sha256::digest(sig).into();
    Hex32::from_bytes(digest) == inc.signature_sha256
}

/// A member's direct entry names its lease by citing it in `seen_heads`: the
/// entry cites exactly one lease entry, and the member held the `write` role
/// as of that lease. Whether the entry counts is the history's counting rule.
fn authorize_member_direct<'s>(
    h: &EntryHeader,
    body: &DataBody,
    lookup: &dyn Fn(&EntryHash) -> Option<&'s AcceptedMeta>,
    leases_held: bool,
) -> Option<RejectReason> {
    if body.grant_at_device.is_some() || body.grant_at_seq.is_some() {
        return Some(RejectReason::Malformed(
            "member direct entry must not carry grant_at",
        ));
    }
    if body.incorporated_from.is_some() {
        return Some(RejectReason::Malformed(
            "member direct entry must not carry incorporated_from",
        ));
    }
    let mut leases = h
        .seen_heads
        .iter()
        .filter(|hash| lookup(hash).is_some_and(|meta| meta.entry.kind() == EntryKind::Lease));
    let (Some(_), None) = (leases.next(), leases.next()) else {
        return Some(RejectReason::Malformed(
            "member direct entry must cite exactly one lease",
        ));
    };
    if leases_held {
        None
    } else {
        Some(RejectReason::Unauthorized(
            "member direct entry needs a history that holds leases",
        ))
    }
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
    match window.role_at(&h.node_key, h.lamport) {
        Some(Role::Submit | Role::Write) => None,
        _ => Some(RejectReason::Unauthorized(
            "proposal requires submit or write grant",
        )),
    }
}

/// Public (`any`) grants may carry `read` or `revoked` only.
pub fn check_grant(body: &crate::entry::GrantBody) -> Option<RejectReason> {
    if body.grantee == crate::kinds::Grantee::Any
        && !matches!(body.role, Role::Read | Role::Revoked)
    {
        return Some(RejectReason::Malformed(
            "any grant role must be read or revoked",
        ));
    }
    if body.role == Role::Revoked && body.until_ms.is_some() {
        return Some(RejectReason::Malformed("a revoke carries no until_ms"));
    }
    None
}

/// A lease must close later than it expires.
pub fn check_lease(body: &LeaseBody) -> Option<RejectReason> {
    if body.closes_at_ms <= body.expires_at_ms {
        return Some(RejectReason::Malformed(
            "lease closes_at_ms must be later than expires_at_ms",
        ));
    }
    None
}

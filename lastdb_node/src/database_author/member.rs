//! Authority carried into the store transaction by a member's record write.

use mutation_log::{AuthorCtx, BookGrant, EntryId, TIME_LIMIT};
use serde::{Deserialize, Serialize};

use super::{Acceptance, DatabaseAuthor, NOT_OWNER};

/// A write grant verified in this database's store before a member write starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MemberWrite {
    hash: EntryId,
    time: u64,
    until_ms: u64,
}

impl MemberWrite {
    pub(crate) fn from_grant(grant: &BookGrant) -> Option<Self> {
        (grant.body.until_ms > grant.position.time.saturating_add(1)
            && grant.position.time.saturating_add(1) < TIME_LIMIT)
            .then_some(Self {
                hash: grant.entry_id,
                time: grant.position.time,
                until_ms: grant.body.until_ms,
            })
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, serde_json::Error> {
        serde_json::to_vec(self)
    }
}

/// Maximum future skew a member's direct write or proposal may carry above local wall clock
/// time before committing to the immutable spool (4 minutes — 60 seconds below the owner
/// node's 5-minute [`relay_protocol::MAX_MEMBER_FUTURE_SKEW_MS`] replay clock-skew clamp;
/// LastDB Cloud relays opaque entries without inspecting entry timestamps).
pub(crate) const MAX_MEMBER_CLIENT_FUTURE_SKEW_MS: u64 =
    relay_protocol::MAX_MEMBER_FUTURE_SKEW_MS - 60_000;

impl DatabaseAuthor {
    pub(super) fn note_order_floor(&self, note: Option<&[u8]>) -> Option<u64> {
        if self.writes_directly() {
            note.and_then(|bytes| Acceptance::decode(bytes).ok())
                .map(|accepted| accepted.time)
        } else {
            note.and_then(|bytes| serde_json::from_slice::<MemberWrite>(bytes).ok())
                .map(|grant| grant.time)
        }
    }

    pub(super) fn cite_write_authority(
        &self,
        author: &mut AuthorCtx,
        order: u64,
        note: Option<&[u8]>,
    ) -> Result<Option<EntryId>, String> {
        if self.writes_directly() {
            return note.map(Acceptance::decode).transpose().map(|acceptance| {
                acceptance.map(|accepted| {
                    author.cite(accepted.proposal, accepted.time);
                    accepted.proposal
                })
            });
        }
        let grant: MemberWrite = note
            .and_then(|bytes| serde_json::from_slice(bytes).ok())
            .ok_or(NOT_OWNER)?;
        if order <= grant.time || order >= grant.until_ms {
            return Err("the member's write grant is outside the write's order window".into());
        }
        let max_order =
            fold_db::clock::unix_millis().saturating_add(MAX_MEMBER_CLIENT_FUTURE_SKEW_MS);
        if order > max_order {
            return Err(
                "the member's write order is too far ahead of local wall clock time".into(),
            );
        }
        author.cite(grant.hash, grant.time);
        Ok(None)
    }
}

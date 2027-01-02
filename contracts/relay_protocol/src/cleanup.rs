//! Protocol refusal helpers, hex-64 id validation, and `blob.drop` form/fence rules
//! (`docs/designs/relay-protocol.md`). No I/O.

use std::collections::BTreeSet;

use crate::{
    BlobDropRequest, ErrorAnswer, ErrorCode, StreamPosition, MAX_DROP_DIGESTS, MAX_DROP_HEADS,
    MINIMUM_PROTOCOL_VERSION,
};

/// A refusal by a protocol rule: the code and the field of the error answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// The error code.
    pub code: ErrorCode,
    /// The field the answer names.
    pub field: &'static str,
}

impl Refusal {
    pub(crate) const fn invalid(field: &'static str) -> Self {
        Self {
            code: ErrorCode::InvalidRequest,
            field,
        }
    }

    pub(crate) const fn unauthorized(field: &'static str) -> Self {
        Self {
            code: ErrorCode::Unauthorized,
            field,
        }
    }

    pub(crate) const fn forbidden(field: &'static str) -> Self {
        Self {
            code: ErrorCode::Forbidden,
            field,
        }
    }

    pub(crate) const fn upgrade_required(field: &'static str) -> Self {
        Self {
            code: ErrorCode::UpgradeRequired,
            field,
        }
    }
}

impl From<Refusal> for ErrorAnswer {
    fn from(refusal: Refusal) -> Self {
        let mut answer = Self::new(refusal.code, refusal.field);
        if refusal.code == ErrorCode::UpgradeRequired {
            answer.minimum_version = Some(MINIMUM_PROTOCOL_VERSION);
        }
        answer
    }
}

/// True for 64 lowercase hex characters: the form of every id and digest on the wire.
#[must_use]
pub fn is_hex64(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl BlobDropRequest {
    /// The form of a `blob.drop` of the owner `owner` (its signer key, 64 hex), before a
    /// relay reads anything. A refusal is 400 `invalid_request` with the field named here:
    ///
    /// - `database_id`: not 64 hex;
    /// - `snapshot`: a stream of another signer or with the owner named (the snapshot stream
    ///   is the owner's, and the owner is implicit), a `stream` that is not 64 hex, or
    ///   no entry (`seq` 0);
    /// - `heads`: more than [`MAX_DROP_HEADS`], a head with no entry, an id that is not 64 hex,
    ///   the owner named as `signer`, the snapshot stream, or a stream named twice;
    /// - `sha256`: none, more than [`MAX_DROP_DIGESTS`], not 64 hex, or a digest named twice.
    pub fn check(&self, owner: &str) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid("database_id"));
        }
        if !is_hex64(&self.snapshot.stream)
            || self.snapshot.signer.is_some()
            || self.snapshot.seq == 0
        {
            return Err(Refusal::invalid("snapshot"));
        }
        let mut streams = BTreeSet::new();
        let heads_fit = self.heads.len() <= MAX_DROP_HEADS
            && self.heads.iter().all(|head| {
                is_hex64(&head.stream)
                    && head.seq > 0
                    && head
                        .signer
                        .as_deref()
                        .is_none_or(|key| is_hex64(key) && key != owner)
                    && (head.signer.is_some() || head.stream != self.snapshot.stream)
                    && streams.insert((head.signer_or(owner), head.stream.as_str()))
            });
        if !heads_fit {
            return Err(Refusal::invalid("heads"));
        }
        let mut digests = BTreeSet::new();
        let digests_fit = !self.blob_id.is_empty()
            && self.blob_id.len() <= MAX_DROP_DIGESTS
            && self
                .blob_id
                .iter()
                .all(|digest| is_hex64(digest) && digests.insert(digest.as_str()));
        if !digests_fit {
            return Err(Refusal::invalid("blob_id"));
        }
        Ok(())
    }

    /// The streams a `blob.drop` is conditional on, each with the field of its 409 `heads`: the
    /// snapshot stream first (`snapshot`), then each listed stream of the owner (`heads`).
    ///
    /// Only the owner's own streams are a condition. A head on another signer's stream (a
    /// member of a shared database) is checked for form by [`Self::check`] and is no condition:
    /// the relay does not ask whether a member still needs a file, and a file goes with the
    /// snapshot or log entry that owns it.
    #[must_use]
    pub fn fenced(&self, owner: &str) -> Vec<(&StreamPosition, &'static str)> {
        self.fenced_for(owner, false)
    }

    /// Include member streams in the fence when write-grant members can publish
    /// record files (`fence_members`).
    #[must_use]
    pub fn fenced_for(
        &self,
        owner: &str,
        fence_members: bool,
    ) -> Vec<(&StreamPosition, &'static str)> {
        let mut streams = Vec::with_capacity(self.heads.len() + 1);
        streams.push((&self.snapshot, "snapshot"));
        for head in &self.heads {
            if fence_members || head.signer_or(owner) == owner {
                streams.push((head, "heads"));
            }
        }
        streams
    }
}

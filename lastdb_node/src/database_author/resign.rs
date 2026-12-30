//! Sign an entry of this device's stream again, as an entry of a new stream.
//!
//! An entry names its stream, its number and the entry before it, and its payload is sealed for
//! that position. So a write that must leave on another stream is a new entry: the same content
//! and the same order value, opened, sealed and signed for the new position.

use std::collections::HashMap;

use fold_db::storage::disk_backup::accepted::LocalEntry;
use mutation_log::{
    author_grant, author_heads, AuthorCtx, EntryId, SealOpener as _, SignedEntry, StreamHead,
    StreamId, StreamKind,
};
use zeroize::Zeroizing;

use super::{sign_direct, DatabaseAuthor};

/// Where the entries signed again went: the old id of each, with its new id and sequence.
pub(crate) type Moved = HashMap<EntryId, (EntryId, u64)>;

/// Whether [`DatabaseAuthor::resign`] can sign `entry` again.
///
/// # Errors
/// Names the kind of entry that it cannot. A proposal is sealed to the owner, so its writer
/// cannot open it. The place of a sealed file is also kept outside the entry.
pub(crate) fn can_resign(entry: &SignedEntry) -> Result<(), &'static str> {
    match entry {
        SignedEntry::Data { body, .. } => match (body.stream, body.file) {
            (StreamKind::Direct, None) => Ok(()),
            (StreamKind::Direct, Some(_)) => Err("an unsent write has an attached file"),
            (StreamKind::Proposal, _) => Err("a proposal to the owner is unsent"),
        },
        SignedEntry::Grant { .. } | SignedEntry::Heads { .. } => Ok(()),
        SignedEntry::Creation { .. }
        | SignedEntry::Snapshot { .. }
        | SignedEntry::NotUnderstood { .. } => {
            Err("an unsent entry has a kind that cannot be signed again")
        }
    }
}

impl DatabaseAuthor {
    /// Sign `entry` of this device's stream as the entry after `previous` on the stream `to`.
    /// An id in `moved` that the entry cites becomes the new one.
    ///
    /// # Errors
    /// Refuses an entry of another stream, and one that [`can_resign`] refuses.
    pub(crate) fn resign(
        &self,
        entry: &SignedEntry,
        to: StreamId,
        previous: Option<&LocalEntry>,
        moved: &Moved,
    ) -> Result<SignedEntry, String> {
        can_resign(entry)?;
        let (header, identity) = (entry.header(), &self.identity);
        if (header.database_id, header.signer, header.stream)
            != (self.database, identity.signer, identity.stream)
        {
            return Err("an unsent entry is not of this device's stream".into());
        }
        let now_at = |id: &EntryId| moved.get(id).map_or(*id, |(new, _)| *new);
        let seen: Vec<EntryId> = header.seen.iter().map(now_at).collect();
        let stream_head = match previous {
            Some(held) => Some(StreamHead {
                entry_id: EntryId::from_hex(&held.hash)
                    .map_err(|_| "the entry before this one has a bad hash".to_owned())?,
                seq: held.seq,
                time: held.time,
            }),
            None => None,
        };
        let ctx = AuthorCtx {
            database_id: self.database,
            signer: identity.signer,
            stream: to,
            stream_head,
            // The entry was signed above everything it cites, and keeps its order value.
            seen_times: vec![0; seen.len()],
            seen,
            time: header.time_ms,
        };
        let signed = match entry {
            SignedEntry::Data { body, .. } => {
                let plain = self
                    .sealer
                    .open(header, &body.payload)
                    .map(Zeroizing::new)
                    .ok_or("an unsent entry does not open with the key of its database")?;
                sign_direct(
                    &ctx,
                    identity,
                    &self.sealer,
                    &plain,
                    None,
                    body.incorporated_from,
                )?
            }
            SignedEntry::Grant { body, .. } => {
                author_grant(&ctx, &identity.signing_key, body.clone())
                    .map_err(|error| error.to_string())?
            }
            SignedEntry::Heads { body, .. } => {
                let mut heads = body.heads.clone();
                for head in &mut heads {
                    if let Some((id, seq)) = moved.get(&head.entry_id) {
                        (head.stream, head.entry_id, head.seq) = (to, *id, *seq);
                    }
                }
                author_heads(&ctx, &identity.signing_key, heads)
                    .map_err(|error| error.to_string())?
            }
            _ => return Err("an unsent entry has a kind that cannot be signed again".into()),
        };
        if signed.header().time_ms != header.time_ms {
            return Err("an unsent entry would not keep its order value".into());
        }
        Ok(signed)
    }
}

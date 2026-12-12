//! `database.reset`: the publisher erases everything a relay holds of one personal database, with
//! no tombstone, so the same database id starts again from its first `birth`. No I/O.
//!
//! It exists for a home copied across a home format change (`lastdb home`): the copy keeps the
//! node identity, the account and the database id, and the relay still holds the old home's
//! streams, so the new home cannot publish its first snapshot. The publisher erases them and
//! publishes again (`docs/designs/relay-protocol.md`, "`database.reset`").
//!
//! The rules are here so the reference relay and the LastDB Cloud relay cannot differ:
//! [`DatabaseResetRequest::check`] is the form, [`reset_permits`] the permission and the fence.
//! What a relay stores and how it deletes it is its own. The order is fixed by this contract:
//! stored files and blob records first, then entries, segments, floors and grants, then the stream
//! heads, and the publisher record last. A half-done reset therefore still has a publisher and
//! still has every head it had not reached, and a repeat of the same request continues it.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::cleanup::{is_hex64, Refusal};
use crate::{ErrorCode, StreamPosition, MAX_DROP_HEADS};

/// The most stream heads one `database.reset` names: as many as a `blob.drop` may.
pub const MAX_RESET_HEADS: usize = MAX_DROP_HEADS;

/// `database.reset`: erase the database while every stream the relay holds of it is exactly as
/// named. Only the publisher of a personal database may.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabaseResetRequest {
    /// The database, 64 lowercase hex.
    pub database_id: String,
    /// The head of every stream of the database, as `log.streams` listed them (the birth and the
    /// snapshot stream included). All are the publisher's: no `writer_key`. At most 1024.
    pub heads: Vec<StreamPosition>,
}

/// The answer to a `database.reset`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DatabaseResetAnswer {
    /// The relay holds nothing of the database any more. Until then the caller sends the same
    /// request again.
    pub done: bool,
    /// Entries this call erased, those of erased segments included.
    pub entries_deleted: u64,
    /// Blobs this call erased.
    pub blobs_deleted: u64,
    /// The stored bytes this call released from the publisher's account.
    pub released_bytes: u64,
}

/// One stream head a relay holds of the database, as it read it before it deletes anything.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldHead<'a> {
    /// The node key that signs the stream, 64 hex.
    pub writer: &'a str,
    /// The stream, 64 hex.
    pub device: &'a str,
    /// The sequence number of its newest entry.
    pub seq: u64,
}

/// What a relay may do with a `database.reset`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetPermit {
    /// Erase what is left, in the order of this contract.
    Erase,
    /// The relay holds nothing of the database: answer `done` and change nothing.
    Nothing,
}

impl DatabaseResetRequest {
    /// The form, before a relay reads anything. A refusal is 400 `invalid_request` naming
    /// `database_id` (not 64 hex) or `heads` (more than [`MAX_RESET_HEADS`], a `writer_key`, a
    /// `device_id` that is not 64 hex, a head with no entry, or a stream named twice).
    pub fn check(&self) -> Result<(), Refusal> {
        if !is_hex64(&self.database_id) {
            return Err(Refusal::invalid("database_id"));
        }
        let mut seen = std::collections::BTreeSet::new();
        let fit = self.heads.len() <= MAX_RESET_HEADS
            && self.heads.iter().all(|head| {
                head.writer_key.is_none()
                    && is_hex64(&head.device_id)
                    && head.writer_seq > 0
                    && seen.insert(head.device_id.as_str())
            });
        if fit {
            Ok(())
        } else {
            Err(Refusal::invalid("heads"))
        }
    }
}

/// Whether the caller `caller` (its verified node key) may erase the database, given what the
/// relay holds of it: the publisher it recorded (`None` when it holds no publisher record), every
/// stream head it holds, and whether any grant row names a key other than the publisher.
///
/// - No publisher and no head: [`ResetPermit::Nothing`] (never held, or already erased).
/// - A head but no publisher: 403 `forbidden` / `database_id` (the publisher record goes last,
///   so this is not a state a reset leaves).
/// - The caller is not the publisher: 403 `forbidden` / `node_key`.
/// - A stream of another writer, or a grant to another key: 403 `forbidden` / `database_id`
///   (a shared database; this route erases only a personal one).
/// - A held head the request does not name, or names at another `writer_seq`: 409 `heads`.
///   Something was written after the caller listed the streams (the old home may still run).
///   Nothing was erased; stop the writer and list again. A named head the relay no longer holds
///   is no refusal: an earlier call of the same reset erased it.
pub fn reset_permits(
    request: &DatabaseResetRequest,
    caller: &str,
    publisher: Option<&str>,
    held: &[HeldHead<'_>],
    grants_to_others: bool,
) -> Result<ResetPermit, Refusal> {
    let Some(publisher) = publisher else {
        return if held.is_empty() {
            Ok(ResetPermit::Nothing)
        } else {
            Err(Refusal::forbidden("database_id"))
        };
    };
    if caller != publisher {
        return Err(Refusal::forbidden("node_key"));
    }
    if grants_to_others || held.iter().any(|head| head.writer != publisher) {
        return Err(Refusal::forbidden("database_id"));
    }
    let named: BTreeMap<&str, u64> = request
        .heads
        .iter()
        .map(|head| (head.device_id.as_str(), head.writer_seq))
        .collect();
    if held
        .iter()
        .any(|head| named.get(head.device).copied() != Some(head.seq))
    {
        return Err(Refusal {
            code: ErrorCode::Heads,
            field: "heads",
        });
    }
    Ok(ResetPermit::Erase)
}

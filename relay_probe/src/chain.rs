//! Authoring of the publisher's streams (creation, grants, data, heads and snapshots) with the
//! product's own author functions, and the frames a node never signs ([`resigned`],
//! [`bad_signature`]).

use app_identity_crypto::SigningKey;
use mutation_log::{
    author_birth, author_data, author_grant, author_heads, author_snapshot, encode_record_payload,
    grant_renewing, grant_until, sign_labelled, verify_labelled, AuthorCtx, DataBody, DatabaseId,
    DeviceHead, DeviceId, FrameError, Grantee, Hex32, NodeKey, Role, SignedEntry, SnapshotBody,
    StreamHead, StreamKind, CREATION_STREAM,
};
use serde_json::Value;

use crate::identity::{now_ms, random_32, Actor, DbBirth};

/// The body of a data entry on `stream`. The probe seals nothing: the bytes a relay stores are
/// opaque to it, so the sealed part is the record key and `bytes` as they are. A proposal starts
/// with 32 bytes in the place of the one-time public key.
pub fn data_body(stream: StreamKind, key: &str, bytes: &[u8], file: Option<Hex32>) -> DataBody {
    let record = encode_record_payload(key, bytes);
    let payload = match stream {
        StreamKind::Direct => record,
        StreamKind::Proposal => [random_32().as_slice(), record.as_slice()].concat(),
    };
    DataBody {
        stream,
        payload,
        file,
        incorporated_from: None,
    }
}

/// A `log.append` item for bytes that are no valid entry: base64url without padding, as a
/// signed entry is sent.
fn raw_item(frame: &[u8]) -> Value {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut text = String::with_capacity(frame.len().div_ceil(3) * 4);
    for chunk in frame.chunks(3) {
        let group = chunk.iter().enumerate().fold(0u32, |group, (at, byte)| {
            group | (u32::from(*byte) << (16 - 8 * at))
        });
        for at in 0..=chunk.len() {
            text.push(char::from(
                ALPHABET[((group >> (18 - 6 * at)) & 63) as usize],
            ));
        }
    }
    Value::String(text)
}

/// The frame of `entry` with one bit of its signature changed, so it no longer verifies.
pub fn bad_signature_frame(entry: &SignedEntry) -> Vec<u8> {
    let mut frame = entry.frame().to_vec();
    // The signature follows the 32 bytes of the signer.
    if let Some(byte) = frame.get_mut(32) {
        *byte ^= 1;
    }
    frame
}

/// [`bad_signature_frame`] as a `log.append` item.
pub fn bad_signature(entry: &SignedEntry) -> Value {
    raw_item(&bad_signature_frame(entry))
}

/// The signed fields of `entry` (header and body) after `edit`, signed again by `key` under
/// `label` (the label of `entry` when `None`), as a `log.append` item. The signature verifies;
/// what the frame says is what a node never signs.
pub fn resigned(
    key: &SigningKey,
    entry: &SignedEntry,
    label: Option<&str>,
    edit: impl FnOnce(&mut Vec<u8>),
) -> Result<Value, String> {
    let read = verify_labelled(entry.frame()).map_err(|e| e.to_string())?;
    let mut bytes = read.bytes.to_vec();
    edit(&mut bytes);
    let frame =
        sign_labelled(key, label.unwrap_or(read.label), &bytes).map_err(|e| e.to_string())?;
    Ok(raw_item(&frame))
}

/// The signed fields of `entry` signed again by `key` under `label`, a label that is no kind
/// of entry this build knows: what a newer LastDB may sign. The frame verifies and reads as an
/// entry that is not understood.
pub fn of_unknown_label(
    key: &SigningKey,
    entry: &SignedEntry,
    label: &str,
) -> Result<SignedEntry, String> {
    let read = verify_labelled(entry.frame()).map_err(|e| e.to_string())?;
    let frame = sign_labelled(key, label, read.bytes).map_err(|e| e.to_string())?;
    SignedEntry::from_frame(&frame).map_err(|e| e.to_string())
}

/// Authoring state of one device stream.
#[derive(Clone)]
pub struct Chain {
    pub device_id: DeviceId,
    head: Option<StreamHead>,
}

impl Chain {
    pub const fn new(device_id: DeviceId) -> Self {
        Self {
            device_id,
            head: None,
        }
    }

    /// The creation stream of a database, at its one entry `birth`.
    pub fn creation(birth: &SignedEntry) -> Self {
        let mut chain = Self::new(CREATION_STREAM);
        chain.advance(birth);
        chain
    }

    /// Current stream head, `None` before the first entry.
    pub const fn head(&self) -> Option<StreamHead> {
        self.head
    }

    /// Make `entry` the new tip after authoring it.
    pub fn advance(&mut self, entry: &SignedEntry) {
        let header = entry.header();
        self.head = Some(StreamHead {
            entry_hash: entry.id(),
            writer_seq: header.writer_seq,
            lamport: header.time,
        });
    }

    /// Tip of the stream as cited by a `heads` entry; `None` before the first entry.
    pub fn tip(&self) -> Option<DeviceHead> {
        self.head.map(|head| DeviceHead {
            device_id: self.device_id,
            writer_seq: head.writer_seq,
            entry_hash: head.entry_hash,
        })
    }
}

/// The database publisher: one node key writing through several device streams.
pub struct Publisher {
    pub actor: Actor,
    pub database_id: DatabaseId,
}

impl Publisher {
    fn author(
        &self,
        chain: &mut Chain,
        sign: impl FnOnce(&AuthorCtx, &SigningKey) -> Result<SignedEntry, FrameError>,
    ) -> Result<SignedEntry, String> {
        let ctx = AuthorCtx {
            database_id: self.database_id,
            node_key: self.actor.node_key,
            device_id: chain.device_id,
            stream_head: chain.head,
            seen_heads: Vec::new(),
            seen_lamports: Vec::new(),
            authored_at_ms: now_ms(),
        };
        let entry = sign(&ctx, &self.actor.signing_key).map_err(|e| e.to_string())?;
        chain.advance(&entry);
        Ok(entry)
    }

    /// The creation of the database: the one entry of its creation stream, on no device stream.
    pub fn birth(&self, birth: &DbBirth) -> Result<SignedEntry, String> {
        author_birth(&self.actor.signing_key, birth.db_salt).map_err(|e| e.to_string())
    }

    /// A read grant that outlasts the probe. Every grant has a grant end.
    pub fn grant_read(&self, chain: &mut Chain, member: NodeKey) -> Result<SignedEntry, String> {
        self.grant_until(chain, member, Role::Read, proof_grant_end())
    }

    /// A grant of `role` that ends at `until_ms` (exclusive). Grants only add and
    /// there is no revoke: this is how the probe ends a member's access.
    pub fn grant_until(
        &self,
        chain: &mut Chain,
        member: NodeKey,
        role: Role,
        until_ms: u64,
    ) -> Result<SignedEntry, String> {
        self.author(chain, |ctx, key| {
            author_grant(
                ctx,
                key,
                grant_until(Grantee::Member(member), role, until_ms),
            )
        })
    }

    /// The `any` read grant, which outlasts the probe: every caller may read.
    pub fn grant_any_read(&self, chain: &mut Chain) -> Result<SignedEntry, String> {
        self.author(chain, |ctx, key| {
            author_grant(
                ctx,
                key,
                grant_until(Grantee::Any, Role::Read, proof_grant_end()),
            )
        })
    }

    /// A submit grant that outlasts the probe.
    pub fn grant_submit(&self, chain: &mut Chain, member: NodeKey) -> Result<SignedEntry, String> {
        self.grant_until(chain, member, Role::Submit, proof_grant_end())
    }

    /// A grant of `role` that ends at `until_ms` and names `renew_until_ms`, the signed intent
    /// that owner devices renew by. A relay checks only `until_ms`.
    pub fn grant_renewing(
        &self,
        chain: &mut Chain,
        member: NodeKey,
        role: Role,
        until_ms: u64,
        renew_until_ms: u64,
    ) -> Result<SignedEntry, String> {
        self.author(chain, |ctx, key| {
            author_grant(
                ctx,
                key,
                grant_renewing(Grantee::Member(member), role, until_ms, renew_until_ms),
            )
        })
    }

    /// A direct data entry, as an owner device writes a record.
    pub fn data(&self, chain: &mut Chain, body: DataBody) -> Result<SignedEntry, String> {
        self.author(chain, |ctx, key| author_data(ctx, key, body))
    }

    pub fn heads(&self, chain: &mut Chain, tips: Vec<DeviceHead>) -> Result<SignedEntry, String> {
        self.author(chain, |ctx, key| author_heads(ctx, key, tips))
    }

    /// A `snapshot` entry: the one `blob/drop` names (`cleanup.rs`) and the one `log/trim` reads (`trim.rs`).
    pub fn snapshot(&self, chain: &mut Chain, body: SnapshotBody) -> Result<SignedEntry, String> {
        self.author(chain, |ctx, key| author_snapshot(ctx, key, body))
    }
}

/// One hour from now: longer than any probe run.
fn proof_grant_end() -> u64 {
    crate::identity::now_ms() + 3_600_000
}

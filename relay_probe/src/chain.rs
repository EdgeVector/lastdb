//! Authoring of the publisher's device streams (birth, grants, data, heads and snapshots) with
//! the product's own author functions.

use app_identity_crypto::SigningKey;
use mutation_log::{
    author_birth, author_data, author_grant, author_heads, author_snapshot, entry_hash,
    grant_renewing, grant_until, AuthorCtx, DataBody, DatabaseId, DeviceHead, DeviceId,
    EncodeError, Grantee, NodeKey, Role, SignedEntry, SnapshotBody, StreamHead,
};

use crate::identity::{now_ms, Actor, DbBirth};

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

    /// Current stream head, `None` before the first entry.
    pub const fn head(&self) -> Option<StreamHead> {
        self.head
    }

    /// Make `entry` the new tip after authoring it.
    pub fn advance(&mut self, entry: &SignedEntry) -> Result<(), String> {
        let hash = entry_hash(entry).map_err(|e| e.to_string())?;
        let header = entry.header();
        self.head = Some(StreamHead {
            entry_hash: hash,
            writer_seq: header.writer_seq,
            lamport: header.lamport,
        });
        Ok(())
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
        sign: impl FnOnce(&AuthorCtx, &SigningKey) -> Result<SignedEntry, EncodeError>,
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
        chain.advance(&entry)?;
        Ok(entry)
    }

    pub fn birth(&self, chain: &mut Chain, birth: &DbBirth) -> Result<SignedEntry, String> {
        self.author(chain, |ctx, key| {
            author_birth(
                ctx,
                key,
                self.actor.node_key,
                birth.db_salt,
                birth.birth_signature.clone(),
                mutation_log::DatabasePolicy::Publisher,
            )
        })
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

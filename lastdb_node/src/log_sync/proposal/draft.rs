//! Proposal draft sealing and signing for a member's device stream.

use fold_db::fold_db_core::mutation_manager::LogRow;
use fold_db::storage::disk_backup::accepted::{LocalEntry, SignedLocal};
use mutation_log::{author_data, AuthorCtx, DatabaseId, EntryHash, NodeKey};

use super::super::chain_author::{head_of, AuthorIdentity};
use super::super::personal::cited::{self, Mine};
use crate::owner_seal::{seal_proposal, ProposalSlot};

/// What a proposal says, before the store gives it its place in this device's stream.
pub(super) struct Draft<'a> {
    pub(super) database: DatabaseId,
    pub(super) owner: NodeKey,
    /// Hash and order value of the birth, and of the qualifying propose grant to this member.
    pub(super) birth: (EntryHash, u64),
    pub(super) grant: (EntryHash, u64),
    /// Expiry (`until_ms`) of `grant`; the signed order value must stay strictly below it.
    pub(super) grant_until_ms: u64,
    pub(super) namespace: &'a str,
    pub(super) record_key: &'a str,
    pub(super) value: &'a [u8],
    pub(super) mutation_id: &'a str,
    pub(super) digest: &'a str,
}

impl Draft<'_> {
    /// Seal and sign the proposal as the entry after `previous`, at order value
    /// `order`, with the rows that commit with it.
    pub(super) fn sign(
        &self,
        identity: &AuthorIdentity,
        previous: Option<&LocalEntry>,
        order: u64,
    ) -> Result<(SignedLocal, Vec<LogRow>), String> {
        if order >= self.grant_until_ms {
            return Err("the proposal's order value is past the cited grant's expiry".to_owned());
        }
        let stream_head = head_of(previous).map_err(|()| "a stream head has a bad hash")?;
        let mut ctx = AuthorCtx {
            database_id: self.database,
            node_key: identity.node_key,
            device_id: identity.device_id,
            stream_head,
            seen_heads: Vec::new(),
            seen_lamports: Vec::new(),
            authored_at_ms: order,
        };
        ctx.cite(self.birth.0, self.birth.1);
        ctx.cite(self.grant.0, self.grant.1);
        // Sealed to the owner, not with the shared read key: no other member may
        // read a proposal before the owner decides it.
        let slot = ProposalSlot {
            database: self.database,
            owner: self.owner,
            node_key: ctx.node_key,
            device_id: ctx.device_id,
            writer_seq: ctx.next_writer_seq(),
        };
        let body = seal_proposal(&slot, self.namespace, self.record_key, self.value)
            .map_err(|_| "the proposal could not be sealed")?;
        let entry = author_data(&ctx, &identity.signing_key, body)
            .map_err(|_| "the proposal could not be signed")?;
        if entry.header().time != order {
            return Err("the proposal's order value is not the one the store gave".to_owned());
        }
        let hash = entry.id();
        let mine = Mine {
            writer_seq: entry.header().writer_seq,
            entry_hash: hash,
            body_sha256: self.digest.to_owned(),
        };
        let rows = cited::own_proposal_rows(&entry, &hash, self.mutation_id, &mine)?;
        let signed = SignedLocal {
            entry: entry.frame().to_vec(),
            hash: hash.to_hex(),
        };
        Ok((signed, rows))
    }
}

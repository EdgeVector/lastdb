//! Typed control results and exact request/reply bindings. No policy or handlers.

#[path = "api_reply_binding.rs"]
mod binding;

use app_identity_crypto::VerifyingKey;
use serde::{Deserialize, Serialize};

use super::{ControlRequest, DownloadUrl, Refusal, UploadUrl};
use crate::{
    storage, ContractError, FileIdentity, Hex32, Lane, NodeKey, Scope, Signed, StatementBody,
    MAX_PAGE_ITEMS, U64,
};

/// One published inventory item, containing permanent references rather than credentials.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryEntry {
    /// Exact published source range and original file digest.
    pub file: FileIdentity,
    /// Permanent immutable commit-manifest object to fetch and verify.
    pub commit: storage::R2ObjectRef,
    /// Digest of the complete signed publication statement.
    pub publication_hash: Hex32,
}

impl InventoryEntry {
    /// Validate metadata framing; complete publication verification remains required.
    pub fn check(&self) -> Result<(), ContractError> {
        self.file.check()?;
        self.commit.check()?;
        if self.commit.kind != storage::R2ObjectKind::CommitManifest
            || self.file.stream.database_id != self.commit.scope.database_id
            || self.publication_hash == Hex32::ZERO
        {
            return Err(ContractError::Invalid("control.inventory.entry"));
        }
        Ok(())
    }
}

/// Fixed reply names paired with the request operation vocabulary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ControlResult {
    /// Same-subject lookup after an Allocate reply was lost.
    AllocationLookup {
        /// Exact original Allocate envelope id being looked up.
        original_request_id: Hex32,
        /// None means unknown/compacted, never proof that no reservation existed.
        allocation: Option<storage::AllocationSpec>,
    },
    /// Node contact and its separately signed bounded service registration.
    ContactRegistered {
        /// Exact requested self-signed contact and current discovery lease.
        registration: crate::discovery::RegisteredContact,
    },
    /// Current contacts under this request's database read authorization.
    ContactsDiscovered {
        /// Bounded ordered page; each contact retains both signatures.
        page: crate::discovery::DiscoveryPage,
    },
    /// Signed publication metadata, obtained before resolving direct file bytes.
    PublicationFound {
        /// Exact requested immutable file's publication statement.
        publication: Signed<storage::Publication>,
    },
    /// Authoritatively issued finite reservation, not a caller-spendable byte token.
    Allocated {
        /// Issued reservation under the authoritative account generation.
        spec: storage::AllocationSpec,
    },
    /// Exact persisted slot state, with credentials only while upload remains authorized.
    Prepared {
        /// Persisted exact upload state, including its service-owned provider plan.
        record: storage::SlotRecord,
        /// Exact part credentials only; absent when preparation is incomplete or terminal.
        uploads: Vec<UploadUrl>,
    },
    /// Previously persisted multipart claim and only the specifically requested parts.
    PartsAuthorized {
        /// Complete durable claim to which all returned parts are bound.
        claim: storage::SlotClaim,
        /// Only requested exact parts, with no initiation/completion permission.
        uploads: Vec<UploadUrl>,
    },
    /// Terminal outcome from the shared slot state machine; pending work returns Retry.
    Finalized {
        /// Durable terminal outcome with its original supporting statements.
        record: storage::SlotRecord,
    },
    /// The exact prior request's durable outcome; never renewed database access.
    Reconciled {
        /// Durable previous state; no new authorization follows from reconciliation.
        record: storage::SlotRecord,
    },
    /// One bounded inventory page, ordered by permanent target/key.
    Inventory {
        /// All entries belong to one stored-log access boundary.
        lane: Lane,
        /// At most MAX_PAGE_ITEMS, also bounded by the signed-control byte limit.
        entries: Vec<InventoryEntry>,
        /// Nonempty opaque continuation token only when more inventory remains.
        next: Option<String>,
    },
    /// One exact, short-lived direct provider GET.
    ReadResolved {
        /// Exact object/version and recipient-bounded temporary GET credential.
        download: DownloadUrl,
    },
    /// Stable bounded error vocabulary with optional retry advice.
    Refused {
        /// Stable category and bounded retry/field metadata.
        refusal: Refusal,
    },
}

/// ExeMem-signed response; URL credentials never serve as permanent recovery locators.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlReply {
    /// Exact account/database/transport epoch from the authenticated request.
    pub scope: Scope,
    /// Exact authenticated requesting node.
    pub subject_node_key: NodeKey,
    /// Stable request identity echoed unchanged.
    pub request_id: Hex32,
    /// Digest of the complete signed request; an id alone cannot bind different inputs.
    pub request_digest: Hex32,
    /// Trusted service response time, not a fresh challenged peer-clock sample.
    pub issued_at_ms: U64,
    /// Applicable current member grant end; absent for owner-only authority.
    pub authorization_until_ms: Option<U64>,
    /// Exact operation result or refusal.
    pub result: ControlResult,
}

impl StatementBody for ControlReply {
    const DOMAIN: &'static str = "lastdb-r2-gossip-control-reply-v1";

    fn check(&self) -> Result<(), ContractError> {
        self.scope.check()?;
        crate::auth::verifying_node_key(self.subject_node_key)?;
        if self.request_id == Hex32::ZERO || self.request_digest == Hex32::ZERO {
            return Err(ContractError::Invalid("control.reply.identity"));
        }
        self.check_result()
    }
}

impl ControlReply {
    fn check_result(&self) -> Result<(), ContractError> {
        match &self.result {
            ControlResult::AllocationLookup {
                original_request_id,
                allocation,
            } => self.check_allocation_lookup(*original_request_id, allocation.as_ref()),
            ControlResult::ContactRegistered { registration } => self.check_contact(registration),
            ControlResult::ContactsDiscovered { page } => {
                page.check()?;
                if page.scope != self.scope
                    || page
                        .contacts
                        .iter()
                        .any(|contact| contact.lease.body.expires_at_ms <= self.issued_at_ms)
                {
                    return Err(ContractError::Invalid("control.reply.discovery"));
                }
                Ok(())
            }
            ControlResult::PublicationFound { publication } => {
                publication.digest()?;
                if publication.body.scope != self.scope {
                    return Err(ContractError::Invalid("control.reply.publication"));
                }
                Ok(())
            }
            ControlResult::Allocated { spec } => {
                spec.check()?;
                if spec.id.scope != self.scope
                    || spec.request_id != self.request_id
                    || spec.subject_node_key != self.subject_node_key
                {
                    return Err(ContractError::Invalid("control.reply.allocation"));
                }
                Ok(())
            }
            ControlResult::Prepared { record, uploads } => {
                self.check_record(record)?;
                let storage::SlotState::Claimed { claim } = &record.state else {
                    return if uploads.is_empty() {
                        Ok(())
                    } else {
                        Err(ContractError::Invalid("control.reply.terminal_urls"))
                    };
                };
                self.check_uploads(claim, uploads)
            }
            ControlResult::PartsAuthorized { claim, uploads } => {
                claim.check()?;
                if claim.intent.id.allocation.scope != self.scope
                    || claim.intent.subject_node_key != self.subject_node_key
                {
                    return Err(ContractError::Invalid("control.reply.parts_claim"));
                }
                self.check_uploads(claim, uploads)
            }
            ControlResult::Finalized { record } => {
                self.check_record(record)?;
                if matches!(
                    record.state,
                    storage::SlotState::Preparing { .. } | storage::SlotState::Claimed { .. }
                ) {
                    return Err(ContractError::Invalid("control.reply.not_finalized"));
                }
                Ok(())
            }
            ControlResult::Reconciled { record } => self.check_record(record),
            ControlResult::Inventory {
                lane,
                entries,
                next,
            } => {
                if entries.len() > MAX_PAGE_ITEMS
                    || next
                        .as_ref()
                        .is_some_and(|next| next.is_empty() || next.len() > 1024)
                    || !entries.windows(2).all(|p| {
                        (p[0].commit.target_id, &p[0].commit.key)
                            < (p[1].commit.target_id, &p[1].commit.key)
                    })
                {
                    return Err(ContractError::Invalid("control.reply.inventory_page"));
                }
                for entry in entries {
                    entry.check()?;
                    if entry.commit.scope != self.scope || entry.file.stream.lane != *lane {
                        return Err(ContractError::Invalid("control.reply.inventory_scope"));
                    }
                }
                Ok(())
            }
            ControlResult::ReadResolved { download } => download.check_authorized(
                &self.scope,
                self.issued_at_ms,
                self.authorization_until_ms.unwrap_or(u64::MAX.into()),
            ),
            ControlResult::Refused { refusal } => refusal.check(),
        }
    }

    fn check_contact(
        &self,
        registration: &crate::discovery::RegisteredContact,
    ) -> Result<(), ContractError> {
        registration.check()?;
        if registration.contact.body.scope != self.scope
            || registration.contact.body.node_key != self.subject_node_key
            || self
                .authorization_until_ms
                .is_some_and(|until| registration.lease.body.expires_at_ms > until)
        {
            return Err(ContractError::Invalid("control.reply.contact"));
        }
        Ok(())
    }

    fn check_allocation_lookup(
        &self,
        original_request_id: Hex32,
        allocation: Option<&storage::AllocationSpec>,
    ) -> Result<(), ContractError> {
        if original_request_id == Hex32::ZERO {
            return Err(ContractError::Invalid("control.reply.allocation_lookup"));
        }
        if let Some(spec) = allocation {
            spec.check()?;
            if spec.request_id != original_request_id
                || spec.id.scope != self.scope
                || spec.subject_node_key != self.subject_node_key
            {
                return Err(ContractError::Invalid("control.reply.allocation_subject"));
            }
        }
        Ok(())
    }

    fn check_record(&self, record: &storage::SlotRecord) -> Result<(), ContractError> {
        record.check()?;
        if record.id.allocation.scope != self.scope {
            return Err(ContractError::Invalid("control.reply.slot_scope"));
        }
        if binding::record_intent(record)
            .is_none_or(|intent| intent.subject_node_key != self.subject_node_key)
        {
            return Err(ContractError::Invalid("control.reply.slot_subject"));
        }
        Ok(())
    }

    fn check_uploads(
        &self,
        claim: &storage::SlotClaim,
        uploads: &[UploadUrl],
    ) -> Result<(), ContractError> {
        if uploads.len() > MAX_PAGE_ITEMS
            || !uploads
                .windows(2)
                .all(|p| p[0].part_number < p[1].part_number)
        {
            return Err(ContractError::Invalid("control.reply.uploads"));
        }
        for upload in uploads {
            upload.check_against_claim(
                claim,
                self.issued_at_ms,
                self.authorization_until_ms.unwrap_or(u64::MAX.into()),
            )?;
        }
        Ok(())
    }
}

/// Verify issuer trust and exact operation/result bindings, without repeating state policy.
pub fn verify_control_reply(
    request: &Signed<ControlRequest>,
    reply: &Signed<ControlReply>,
    issuer: &VerifyingKey,
) -> Result<(), ContractError> {
    reply.verify(issuer)?;
    let expected = &request.body;
    let actual = &reply.body;
    if expected.scope != actual.scope
        || expected.subject_node_key != actual.subject_node_key
        || expected.request_id != actual.request_id
        || request.digest()? != actual.request_digest
    {
        return Err(ContractError::Invalid("control.reply.request"));
    }
    binding::check(expected, actual)
}

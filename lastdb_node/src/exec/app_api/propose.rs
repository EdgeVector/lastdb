//! A write by a node that may only propose.
//!
//! The write call asks `mutation_log::admit` what this node's key may do in the
//! database (`write_path`). Where it may only propose, the write becomes a signed
//! proposal, signed by `log_sync::submit_share_write`. The answer is
//! `pending` with the proposal's id. A node that may decide the proposal
//! publishes it, or does not.

use mutation_log::{
    ExpectAbsent, ExpectRevision, ProposalChange, ProposalDocument, ProposalKey, ProposalKind,
};

use super::bad;
use super::database::{target, Target};
use crate::exec::reply::{json_ok, HostError};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::log_sync::{ContributionError, WritePath};
use lastdb_api::limits::headers::IDEMPOTENCY_KEY;
use lastdb_api::write::StatusPending;
use lastdb_api::{
    ErrorCode, ErrorDetail, ErrorDetailRuleRefusal, FilePatch, RuleRefusalCode, WriteItem,
    WritePending, WriteReply,
};

const NO_PERMISSION: &str = "this node holds no permission to write in this database";
const ONE_MUTATION: &str = "this node may only propose changes to this database, and a \
                            proposal is decided one record at a time: send one mutation";
const NO_FILE: &str = "this node may only propose changes to this database, and a proposal \
                       carries no file";
const KEY_FORMAT: &str = "Idempotency-Key must be a lowercase hyphenated UUID";
/// The codes of the record rule a member's device runs on its own proposal.
const RETRY_AFTER_SECS: u64 = lastdb_api::limits::SHARE_RETRY_AFTER_SECS;

/// A proposal that this node signed and queued.
pub(in crate::exec) struct Pending {
    mutation_id: uuid::Uuid,
    sequence: u64,
}

impl Pending {
    /// The 202 answer of the write call: the write waits for a node that may decide it.
    pub(super) fn response(&self) -> UdsResponse {
        let payload = WriteReply::Pending(WritePending {
            status: StatusPending,
            mutation_id: self.mutation_id.to_string(),
            submission_sequence: self.sequence,
        });
        let mut response = json_ok(&payload);
        if response.status == 200 {
            response.status = 202;
            response.reason = "Accepted";
        }
        response
    }
}

/// The refusal of a write by a node whose key may neither write directly nor propose.
pub(super) fn no_permission() -> HostError {
    HostError::new(ErrorCode::PermissionDenied, NO_PERMISSION)
}

/// A non-nil lowercase hyphenated UUID, the id of a proposal.
pub(in crate::exec) fn mutation_id(text: &str) -> Option<uuid::Uuid> {
    let id = uuid::Uuid::parse_str(text).ok()?;
    (!id.is_nil() && id.to_string() == text).then_some(id)
}

/// The `Idempotency-Key` of a write, when it carries one. A write that becomes a proposal
/// is signed once for one key; a write the node applies does not read it.
pub(super) fn idempotency_key(req: &UdsRequest) -> Result<Option<uuid::Uuid>, HostError> {
    match req.header(IDEMPOTENCY_KEY) {
        None => Ok(None),
        Some(text) => mutation_id(text).map(Some).ok_or_else(|| bad(KEY_FORMAT)),
    }
}

/// The database a write names and what `admit` lets this node's key do with a record write
/// there.
pub(super) async fn write_path(
    host: &Host,
    selector: Option<&str>,
) -> Result<(Target, WritePath), HostError> {
    let target = target(selector, host)?;
    let path = crate::log_sync::write_path(host, &target.id, &target.store)
        .await
        .map_err(|error| {
            HostError::new(ErrorCode::Busy, error).with_retry_after(RETRY_AFTER_SECS)
        })?;
    Ok((target, path))
}

/// Sign `items` as a proposal to the database `target` and queue it for a node that may
/// decide it. `key` names the proposal; without one the node makes the id.
pub(super) async fn propose(
    host: &Host,
    target: &Target,
    items: Vec<WriteItem>,
    key: Option<uuid::Uuid>,
) -> Result<Pending, HostError> {
    let Ok([item]) = <[WriteItem; 1]>::try_from(items) else {
        return Err(bad(ONE_MUTATION));
    };
    let document = document(item)?;
    let mutation_id = key.unwrap_or_else(uuid::Uuid::new_v4);
    propose_document(host, target, &mutation_id, &document).await
}

/// Sign the proposal document `document` under `mutation_id`, or find the one already signed.
async fn propose_document(
    host: &Host,
    target: &Target,
    mutation_id: &uuid::Uuid,
    document: &[u8],
) -> Result<Pending, HostError> {
    let sequence = crate::log_sync::submit_share_write(host, &target.id, mutation_id, document)
        .await
        .map_err(|error| contribution_error(&error))?;
    Ok(Pending {
        mutation_id: *mutation_id,
        sequence,
    })
}

/// The proposal key of a request key.
fn proposal_key(key: &lastdb_api::KeyInput) -> ProposalKey {
    ProposalKey {
        hash: key.hash.clone(),
        range: key.range.clone(),
    }
}

/// The proposal document of one write item: what the node signs.
fn document(item: WriteItem) -> Result<Vec<u8>, HostError> {
    let document = match item {
        WriteItem::Create(m) => {
            if m.file.is_some() || m.inline_file.is_some() {
                return Err(bad(NO_FILE));
            }
            ProposalDocument {
                kind: ProposalKind::Mutation,
                schema: m.schema.0,
                key_value: proposal_key(&m.key),
                change: ProposalChange::Create {
                    expected: ExpectAbsent::Absent,
                    record: m.record.0,
                },
            }
        }
        WriteItem::Replace(m) => {
            if !matches!(m.file, FilePatch::Absent) || !matches!(m.inline_file, FilePatch::Absent) {
                return Err(bad(NO_FILE));
            }
            ProposalDocument {
                kind: ProposalKind::Mutation,
                schema: m.schema.0,
                key_value: proposal_key(&m.key),
                change: ProposalChange::Replace {
                    expected: ExpectRevision::Revision {
                        revision: m.revision,
                    },
                    record: m.record.0,
                },
            }
        }
        WriteItem::Delete(m) => ProposalDocument {
            kind: ProposalKind::Mutation,
            schema: m.schema.0,
            key_value: proposal_key(&m.key),
            change: ProposalChange::Delete {
                expected: ExpectRevision::Revision {
                    revision: m.revision,
                },
            },
        },
    };
    serde_json::to_vec(&document)
        .map_err(|_| HostError::new(ErrorCode::Internal, "cannot encode the proposal"))
}

/// A refusal of the proposal path, in the terms of the route.
fn contribution_error(error: &ContributionError) -> HostError {
    let message = error.to_string();
    match error {
        ContributionError::Unavailable => {
            HostError::new(ErrorCode::Busy, message).with_retry_after(RETRY_AFTER_SECS)
        }
        ContributionError::Forbidden => HostError::new(ErrorCode::PermissionDenied, message),
        ContributionError::Invalid => HostError::new(ErrorCode::InvalidRequest, message),
        ContributionError::Conflict => HostError::new(ErrorCode::Conflict, message),
        ContributionError::NotCreator => rule_refusal(RuleRefusalCode::NotRecordCreator, message),
        ContributionError::ExpectedState => {
            rule_refusal(RuleRefusalCode::ExpectedStateMismatch, message)
        }
    }
}

/// The member's device ran the owner's record rule on its own proposal and refused it.
/// Nothing was signed, so nothing waits and nothing is sent.
fn rule_refusal(code: RuleRefusalCode, message: String) -> HostError {
    let wire = match code {
        RuleRefusalCode::NotRecordCreator => ErrorCode::NotRecordCreator,
        RuleRefusalCode::ExpectedStateMismatch => ErrorCode::ExpectedStateMismatch,
    };
    let detail = ErrorDetail::RuleRefusal(ErrorDetailRuleRefusal {
        error: code,
        message: message.clone(),
    });
    HostError::new(wire, message).with_detail(detail)
}

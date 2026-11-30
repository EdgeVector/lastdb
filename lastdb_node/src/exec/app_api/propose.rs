//! A write by a node that may only propose.
//!
//! The write call asks `mutation_log::admit` what this node's key may do in the
//! database (`write_path`). Where it may only propose, the write becomes a signed
//! proposal: the same document the `change` and `submissions` calls take, signed
//! by the same function (`log_sync::submit_share_write`). The answer is
//! `pending` with the proposal's id. A node that may decide the proposal
//! publishes it, or does not.

use serde_json::{json, Value};

use super::bad;
use super::database::{write_target, Target};
use super::write::{FileInput, Op, WriteItem};
use crate::exec::reply::{json_ok, HostError};
use crate::host::Host;
use crate::lastdb_uds::uds_http::{UdsRequest, UdsResponse};
use crate::log_sync::{ContributionError, WritePath};

const NO_PERMISSION: &str = "this node holds no permission to write in this database";
const ONE_MUTATION: &str = "this node may only propose changes to this database, and a \
                            proposal is decided one record at a time: send one mutation";
const NO_FILE: &str = "this node may only propose changes to this database, and a proposal \
                       carries no file";
const KEY_FORMAT: &str = "Idempotency-Key must be a lowercase hyphenated UUID";
/// The codes of the record rule a member's device runs on its own proposal.
const NOT_RECORD_CREATOR: &str = "not_record_creator";
const EXPECTED_STATE_MISMATCH: &str = "expected_state_mismatch";
const RETRY_AFTER_SECS: u64 = crate::exec::database_share::RETRY_AFTER_SECS;

/// A proposal that this node signed and queued.
pub(in crate::exec) struct Pending {
    pub(in crate::exec) mutation_id: uuid::Uuid,
    pub(in crate::exec) sequence: u64,
}

impl Pending {
    /// The 202 answer of the write call: the write waits for a node that may decide it.
    pub(super) fn response(&self) -> UdsResponse {
        self.accepted("pending", false)
    }

    /// The 202 answer with `status`, and `ok` for the calls that carry it.
    pub(in crate::exec) fn accepted(&self, status: &str, with_ok: bool) -> UdsResponse {
        let mut body = json!({
            "status": status, "mutation_id": self.mutation_id.to_string(),
            "submission_sequence": self.sequence,
        });
        if with_ok {
            body["ok"] = json!(true);
        }
        let mut response = json_ok(&body);
        if response.status == 200 {
            response.status = 202;
            response.reason = "Accepted";
        }
        response
    }
}

/// The refusal of a write by a node whose key may neither write directly nor propose.
pub(super) fn no_permission() -> HostError {
    HostError::new(403, NO_PERMISSION)
}

/// The refusal the proposal calls (`change`, `submissions`) give a node whose key may not
/// propose: the one the proposal path gives.
pub(in crate::exec) fn may_not_propose() -> HostError {
    contribution_error(&ContributionError::Forbidden)
}

/// A non-nil lowercase hyphenated UUID, the id of a proposal.
pub(in crate::exec) fn mutation_id(text: &str) -> Option<uuid::Uuid> {
    let id = uuid::Uuid::parse_str(text).ok()?;
    (!id.is_nil() && id.to_string() == text).then_some(id)
}

/// The `Idempotency-Key` of a write, when it carries one. A write that becomes a proposal
/// is signed once for one key; a write the node applies does not read it.
pub(super) fn idempotency_key(req: &UdsRequest) -> Result<Option<uuid::Uuid>, HostError> {
    match req.header("Idempotency-Key") {
        None => Ok(None),
        Some(text) => mutation_id(text).map(Some).ok_or_else(|| bad(KEY_FORMAT)),
    }
}

/// The database a write names and what `admit` lets this node's key do with a record write
/// there. The write call, `change` and `submissions` all ask here.
pub(in crate::exec) async fn write_path(
    host: &Host,
    selector: Option<&str>,
) -> Result<(Target, WritePath), HostError> {
    let target = write_target(selector, host)?;
    let path = crate::log_sync::write_path(host, &target.id, &target.store)
        .await
        .map_err(|error| HostError::new(503, error).with_retry_after(RETRY_AFTER_SECS))?;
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
pub(in crate::exec) async fn propose_document(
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

/// The proposal document of one write item: what `change` and `submissions` take.
fn document(item: WriteItem) -> Result<Vec<u8>, HostError> {
    if !matches!(item.file, FileInput::Absent) || !matches!(item.inline_file, FileInput::Absent) {
        return Err(bad(NO_FILE));
    }
    let (mutation_type, expected) = match (item.op, item.revision) {
        (Op::Create, _) => ("create", json!({ "type": "absent" })),
        (Op::Replace, Some(revision)) => (
            "replace",
            json!({ "type": "revision", "revision": revision }),
        ),
        (Op::Delete, Some(revision)) => (
            "delete",
            json!({ "type": "revision", "revision": revision }),
        ),
        (Op::Replace | Op::Delete, None) => {
            return Err(bad("a replace or a delete names the revision it expects"));
        }
    };
    let mut document = json!({
        "type": "mutation", "schema": item.schema, "key_value": item.key,
        "mutation_type": mutation_type, "expected": expected,
    });
    if item.op != Op::Delete {
        document["record"] = json!(item.record.unwrap_or_default());
        if !item.alternates.is_empty() {
            document["alternates"] = json!(item.alternates);
        }
    }
    serde_json::to_vec(&document).map_err(|_| HostError::new(500, "cannot encode the proposal"))
}

/// A refusal of the proposal path, in the terms of the route.
fn contribution_error(error: &ContributionError) -> HostError {
    let message = error.to_string();
    match error {
        ContributionError::Unavailable => {
            HostError::new(503, message).with_retry_after(RETRY_AFTER_SECS)
        }
        ContributionError::Forbidden => HostError::new(403, message),
        ContributionError::Invalid => HostError::new(400, message),
        ContributionError::Conflict => HostError::new(409, message),
        ContributionError::NotCreator => rule_refusal(403, NOT_RECORD_CREATOR, message),
        ContributionError::ExpectedState => rule_refusal(409, EXPECTED_STATE_MISMATCH, message),
    }
}

/// The member's device ran the owner's record rule on its own proposal and refused it.
/// Nothing was signed, so nothing waits and nothing is sent.
fn rule_refusal(status: u16, code: &'static str, message: String) -> HostError {
    let body: Value = json!({ "error": code, "message": message });
    HostError::structured(status, message, body).with_code(code)
}

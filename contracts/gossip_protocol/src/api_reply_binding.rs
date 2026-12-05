//! Exact operation/result matching; no quota or storage-state policy.

use super::{ControlReply, ControlResult};
use crate::api::{ControlOperation, ControlRequest};
use crate::ContractError;

pub(super) fn check(request: &ControlRequest, reply: &ControlReply) -> Result<(), ContractError> {
    match (&request.operation, &reply.result) {
        (_, ControlResult::Refused { .. }) => Ok(()),
        (
            ControlOperation::LookupAllocation {
                original_request_id,
            },
            ControlResult::AllocationLookup {
                original_request_id: found,
                ..
            },
        ) if original_request_id == found => Ok(()),
        (
            ControlOperation::RegisterContact { contact },
            ControlResult::ContactRegistered { registration },
        ) if *contact == registration.contact => Ok(()),
        (
            ControlOperation::DiscoverContacts { limit, .. },
            ControlResult::ContactsDiscovered { page },
        ) if page.contacts.len() as u64 <= limit.get() => Ok(()),
        (
            ControlOperation::GetPublication { file },
            ControlResult::PublicationFound { publication },
        ) if *file == publication.body.file => Ok(()),
        (ControlOperation::Allocate { intent }, ControlResult::Allocated { spec })
            if spec.purpose == intent.purpose
                && spec.slot_capacities == intent.slot_capacities
                && spec.expires_at_ms <= intent.requested_not_after_ms =>
        {
            Ok(())
        }
        (ControlOperation::PrepareUpload { intent }, ControlResult::Prepared { record, .. })
            if intent.id == record.id && record_intent(record) == Some(intent.as_ref()) =>
        {
            Ok(())
        }
        (
            ControlOperation::AuthorizeParts {
                slot,
                part_numbers,
                requested_not_after_ms,
            },
            ControlResult::PartsAuthorized {
                claim,
                uploads,
                next_part,
            },
        ) if *slot == claim.intent.id
            && !uploads.is_empty()
            && uploads.len() <= part_numbers.len()
            && *next_part == part_numbers.get(uploads.len()).copied()
            && uploads.iter().zip(part_numbers).all(|(url, part)| {
                url.part_number == *part && url.lease.expires_at_ms <= *requested_not_after_ms
            }) =>
        {
            Ok(())
        }
        (ControlOperation::Finalize { slot }, ControlResult::Finalized { record })
        | (ControlOperation::Reconcile { slot }, ControlResult::Reconciled { record })
            if *slot == record.id =>
        {
            Ok(())
        }
        (
            ControlOperation::Inventory {
                lane,
                stream,
                limit,
                ..
            },
            ControlResult::Inventory {
                lane: actual_lane,
                entries,
                ..
            },
        ) if lane == actual_lane
            && entries.len() as u64 <= limit.get()
            && stream
                .as_ref()
                .is_none_or(|stream| entries.iter().all(|entry| entry.file.stream == *stream)) =>
        {
            Ok(())
        }
        (
            ControlOperation::ResolveRead {
                object,
                evidence,
                requested_not_after_ms,
            },
            ControlResult::ReadResolved { download },
        ) if *object == download.object
            && *evidence == download.evidence
            && download.lease.expires_at_ms <= *requested_not_after_ms =>
        {
            Ok(())
        }
        _ => Err(ContractError::Invalid("control.reply.operation")),
    }
}

pub(super) fn record_intent(
    record: &crate::storage::SlotRecord,
) -> Option<&crate::storage::UploadIntent> {
    match &record.state {
        crate::storage::SlotState::Preparing { intent, .. } => Some(intent),
        crate::storage::SlotState::Claimed { claim }
        | crate::storage::SlotState::Published { claim, .. }
        | crate::storage::SlotState::Stored { claim, .. } => Some(&claim.intent),
        crate::storage::SlotState::Abandoned {
            preparing, claim, ..
        } => preparing
            .as_deref()
            .or_else(|| claim.as_ref().map(|claim| &claim.intent)),
    }
}

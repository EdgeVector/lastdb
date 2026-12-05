//! Structural control-operation bindings. Authorization and state decisions remain shared.

use crate::{storage, ContractError, FileIdentity, Scope, MAX_PAGE_ITEMS, U64};

use super::{AllocationIntent, ControlOperation, ControlRequest};

pub(super) fn check_operation(request: &ControlRequest) -> Result<(), ContractError> {
    match &request.operation {
        ControlOperation::LookupAllocation {
            original_request_id,
        } => {
            if *original_request_id == crate::Hex32::ZERO {
                return Err(ContractError::Invalid(
                    "control.lookup_allocation.request_id",
                ));
            }
            Ok(())
        }
        ControlOperation::RegisterContact { contact } => {
            contact.verify(&crate::auth::verifying_node_key(request.subject_node_key)?)?;
            if contact.body.node_key != request.subject_node_key
                || contact.body.scope != request.scope
            {
                return Err(ContractError::Invalid("control.contact.binding"));
            }
            Ok(())
        }
        ControlOperation::DiscoverContacts { after, limit } => check_page(after, *limit),
        ControlOperation::Allocate { intent } => check_allocation(request, intent),
        ControlOperation::PrepareUpload { intent } => {
            intent.check()?;
            check_slot_scope(request.scope, &intent.id)?;
            if intent.subject_node_key != request.subject_node_key {
                return Err(ContractError::Invalid("control.prepare.subject"));
            }
            Ok(())
        }
        ControlOperation::AuthorizeParts {
            slot,
            part_numbers,
            requested_not_after_ms,
        } => {
            check_slot_scope(request.scope, slot)?;
            if part_numbers.is_empty()
                || part_numbers.len() > storage::MAX_UPLOAD_PARTS
                || part_numbers.iter().any(|number| {
                    number.get() == 0 || number.get() > storage::MAX_UPLOAD_PARTS as u64
                })
                || !part_numbers.windows(2).all(|p| p[0] < p[1])
                || requested_not_after_ms.get() == 0
            {
                return Err(ContractError::Invalid("control.parts"));
            }
            Ok(())
        }
        ControlOperation::Finalize { slot } | ControlOperation::Reconcile { slot } => {
            check_slot_scope(request.scope, slot)
        }
        ControlOperation::Inventory {
            lane,
            stream,
            after,
            limit,
        } => {
            check_page(after, *limit)?;
            if let Some(stream) = stream {
                stream.check()?;
                if stream.database_id != request.scope.database_id || stream.lane != *lane {
                    return Err(ContractError::Invalid("control.inventory.scope"));
                }
            }
            Ok(())
        }
        ControlOperation::GetPublication { file } => check_file_scope(request.scope, file),
        ControlOperation::ResolveRead {
            object,
            evidence,
            requested_not_after_ms,
        } => {
            object.check()?;
            evidence.check()?;
            if object.scope() != &request.scope || requested_not_after_ms.get() == 0 {
                return Err(ContractError::Invalid("control.read.scope"));
            }
            if matches!(object, storage::PhysicalObject::R2(value)
                if value.kind == storage::R2ObjectKind::ControlRecord)
            {
                return Err(ContractError::Invalid("control.read.service_record"));
            }
            Ok(())
        }
    }
}

fn check_allocation(
    request: &ControlRequest,
    intent: &AllocationIntent,
) -> Result<(), ContractError> {
    // Generation 1 is used only for existing structural checks. The account CAS
    // chooses the actual generation and separately applies its quota predicate.
    storage::AllocationSpec {
        id: storage::AllocationId {
            scope: request.scope,
            generation: 1u64.into(),
        },
        subject_node_key: request.subject_node_key,
        request_id: request.request_id,
        purpose: intent.purpose.clone(),
        slot_capacities: intent.slot_capacities.clone(),
        expires_at_ms: intent.requested_not_after_ms,
    }
    .check()?;
    if intent.requested_not_after_ms.get() == 0 {
        return Err(ContractError::Invalid("control.allocate.expiry"));
    }
    Ok(())
}

fn check_slot_scope(scope: Scope, slot: &storage::SlotId) -> Result<(), ContractError> {
    slot.check()?;
    if slot.allocation.scope != scope {
        return Err(ContractError::Invalid("control.slot.scope"));
    }
    Ok(())
}

fn check_file_scope(scope: Scope, file: &FileIdentity) -> Result<(), ContractError> {
    file.check()?;
    if file.stream.database_id != scope.database_id {
        return Err(ContractError::Invalid("control.file.scope"));
    }
    Ok(())
}

fn check_page(after: &Option<String>, limit: U64) -> Result<(), ContractError> {
    if limit.get() == 0
        || limit.get() > MAX_PAGE_ITEMS as u64
        || after
            .as_ref()
            .is_some_and(|value| value.is_empty() || value.len() > 1024)
    {
        return Err(ContractError::Invalid("control.page"));
    }
    Ok(())
}

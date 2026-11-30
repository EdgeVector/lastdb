//! The refusal of a write that sends a value for a marked field.
//!
//! A schema may mark a field as an alternate key or as sorted. LastDB computes
//! the entry of each record under such a key from the record, in the
//! transaction of the write. A caller that sends an address for it is
//! refused, so no app can believe it controls the value.

use super::super::bad;
use super::{Op, WriteItem};
use crate::exec::reply::HostError;
use crate::host::Host;

/// Refuse a `create` or a `replace` that names a marked field in `alternates`.
pub(super) fn refuse_sent_values(host: &Host, items: &[WriteItem]) -> Result<(), HostError> {
    for (index, item) in items.iter().enumerate() {
        if item.op == Op::Delete || item.alternates.is_empty() {
            continue;
        }
        let schema = host
            .records()?
            .schema_manager()
            .get_schema_metadata(&item.schema)?;
        let keys = schema
            .as_ref()
            .and_then(|schema| schema.record_keys.as_ref());
        let computed = item.alternates.keys().find(|name| {
            keys.is_some_and(|keys| {
                keys.alternates
                    .get(*name)
                    .is_some_and(|k| k.fields.is_some())
            })
        });
        if let Some(name) = computed {
            return Err(bad(format!(
                "{name} is a field marked as an alternate key; LastDB computes its entries from the record, and a write sends no value for it"
            ))
            .at(index));
        }
    }
    Ok(())
}

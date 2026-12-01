//! A read through a field marked as an alternate key or as sorted.
//!
//! `via` names the field. The hash is a value of that field; a sorted field
//! takes none. `prefix`, `start` and `end` are lists of typed values, one for
//! each `order_by` part from the left: a leading run of whole parts. `start`
//! is included and `end` is not, both in the key's own order, and either may
//! be left out. LastDB turns the values into the stored order-preserving text
//! (`schema_types::typed_key`); the store reads that text as a range.

use fold_db::schema::types::field::HashRangeFilter;
use schema_types::typed_key::ComputedKey;
use serde_json::Value;

use super::super::bad;
use super::ReadItem;
use crate::exec::reply::HostError;
use crate::host::Host;

/// Sorts after every stored range: the end of a read with no `end`.
const LAST: &str = "\u{10FFFF}";

/// The filter of a read through a marked field. `None` when `via` does not
/// name one: no `via`, or a name the schema does not declare, which the
/// store refuses.
pub(super) fn filter(host: &Host, item: &ReadItem) -> Result<Option<HashRangeFilter>, HostError> {
    let Some(field) = item.via.as_deref() else {
        return Ok(None);
    };
    let Some(schema) = host
        .records()?
        .schema_manager()
        .get_schema_metadata(&item.schema)?
    else {
        return Ok(None);
    };
    let keys = schema.record_keys.as_ref();
    let Some(key) = keys.and_then(|keys| keys.alternates.get(field)?.fields.as_ref()) else {
        return Ok(None);
    };
    let parts = |value: &Value| -> Result<String, HostError> {
        let list = match value {
            Value::Array(list) => list.as_slice(),
            one => std::slice::from_ref(one),
        };
        key.read_parts(&schema, list).map_err(bad)
    };
    let hash_of = |hash: Option<&str>| -> Result<String, HostError> {
        let value = hash.map(|hash| Value::String(hash.to_owned()));
        key.read_hash(&schema, value.as_ref()).map_err(bad)
    };
    match (&item.key, &item.range) {
        (Some(point), None) if point.range.is_none() => Ok(Some(HashRangeFilter::HashKey(
            hash_of(point.hash.as_deref())?,
        ))),
        (Some(_), None) => Err(bad(
            "a read through a marked field names its ordered parts in range.prefix, not key.range",
        )),
        (None, Some(range)) => {
            let hash = hash_of(range.hash.as_deref())?;
            bounded(key, hash, [&range.prefix, &range.start, &range.end], parts).map(Some)
        }
        _ => Err(bad("a read names exactly one of key or range")),
    }
}

fn bounded(
    key: &ComputedKey,
    hash: String,
    [prefix, start, end]: [&Option<Value>; 3],
    parts: impl Fn(&Value) -> Result<String, HostError>,
) -> Result<HashRangeFilter, HostError> {
    if key.parts.is_empty() && (prefix.is_some() || start.is_some() || end.is_some()) {
        return Err(bad(
            "this field has no order_by; the read names its value alone",
        ));
    }
    match (prefix, start, end) {
        (None, None, None) => Ok(HashRangeFilter::HashKey(hash)),
        (Some(prefix), None, None) => {
            let prefix = parts(prefix)?;
            Ok(if prefix.is_empty() {
                HashRangeFilter::HashKey(hash)
            } else {
                HashRangeFilter::HashRangePrefix { hash, prefix }
            })
        }
        (None, start, end) => Ok(HashRangeFilter::HashRangeRange {
            hash,
            start: start.as_ref().map(&parts).transpose()?.unwrap_or_default(),
            end: match end {
                Some(end) => parts(end)?,
                None => LAST.to_owned(),
            },
        }),
        _ => Err(bad("range takes a prefix, or a start and an end, not both")),
    }
}

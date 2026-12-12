//! A read through a field marked as an alternate key or as sorted.
//!
//! `via` names the field. The hash is a value of that field; a sorted field
//! takes none. `prefix`, `start` and `end` are lists of typed values, one for
//! each `order_by` part from the left: a leading run of whole parts. `start`
//! is included and `end` is not, both in the key's own order, and either may
//! be left out. LastDB turns the values into the stored order-preserving text
//! (`schema_types::typed_key`); the store reads that text as a range.

use fold_db::schema::types::field::HashRangeFilter;
use lastdb_api::{OrderValue, Range, ReadItem};
use schema_types::typed_key::ComputedKey;
use serde_json::Value;

use super::super::bad;
use crate::exec::reply::HostError;
use crate::host::Host;

/// Sorts after every stored range: the end of a read with no `end`.
const LAST: &str = "\u{10FFFF}";

/// The bounds of a read through a marked field, as typed values for each `order_by` part.
struct Bounds {
    hash: Option<String>,
    prefix: Option<Vec<OrderValue>>,
    start: Option<Vec<OrderValue>>,
    end: Option<Vec<OrderValue>>,
}

/// The filter of a read through a marked field. `None` when `via` does not
/// name one: no `via`, or a name the schema does not declare, which the
/// store refuses.
pub(super) fn filter(host: &Host, item: &ReadItem) -> Result<Option<HashRangeFilter>, HostError> {
    let Some(shared) = super::common(item) else {
        return Ok(None);
    };
    let Some(field) = shared.via else {
        return Ok(None);
    };
    let Some(schema) = host
        .records()?
        .schema_manager()
        .get_schema_metadata(&shared.schema.0)?
    else {
        return Ok(None);
    };
    let keys = schema.record_keys.as_ref();
    let Some(key) = keys.and_then(|keys| keys.alternates.get(field)?.fields.as_ref()) else {
        return Ok(None);
    };
    let parts = |values: &[OrderValue]| -> Result<String, HostError> {
        // The key encoder reads each part as the field value it orders: a JSON scalar.
        let list: Vec<Value> = values
            .iter()
            .map(|value| match value {
                OrderValue::String(text) => Value::String(text.clone()),
                OrderValue::Integer(number) => Value::from(*number),
                OrderValue::Boolean(flag) => Value::Bool(*flag),
            })
            .collect();
        key.read_parts(&schema, &list).map_err(bad)
    };
    let hash_of = |hash: Option<&str>| -> Result<String, HostError> {
        let value = hash.map(|hash| Value::String(hash.to_owned()));
        key.read_hash(&schema, value.as_ref()).map_err(bad)
    };
    let range = match item {
        ReadItem::ByKey(read) if read.key.range.is_none() => {
            let hash = hash_of(Some(read.key.hash.as_str()))?;
            return Ok(Some(HashRangeFilter::HashKey(hash)));
        }
        ReadItem::ByKey(_) => {
            return Err(bad(
                "a read through a marked field names its ordered parts in range.prefix, not key.range",
            ));
        }
        ReadItem::ByRange(read) => &read.range,
        ReadItem::KeyList(_) => return Ok(None),
    };
    let text = |value: &str| vec![OrderValue::String(value.to_owned())];
    let bounds = match range {
        Range::All(r) => Bounds {
            hash: Some(r.hash.clone()),
            prefix: None,
            start: None,
            end: None,
        },
        Range::Prefix(r) => Bounds {
            hash: Some(r.hash.clone()),
            prefix: Some(text(&r.prefix)),
            start: None,
            end: None,
        },
        Range::Bounds(r) => Bounds {
            hash: Some(r.hash.clone()),
            prefix: None,
            start: Some(text(&r.start)),
            end: Some(text(&r.end)),
        },
        Range::Sorted(_) => Bounds {
            hash: None,
            prefix: None,
            start: None,
            end: None,
        },
        Range::FieldPrefix(r) => Bounds {
            hash: r.hash.clone(),
            prefix: Some(r.prefix.clone()),
            start: None,
            end: None,
        },
        Range::FieldFrom(r) => Bounds {
            hash: r.hash.clone(),
            prefix: None,
            start: Some(r.start.clone()),
            end: r.end.clone(),
        },
        Range::FieldUntil(r) => Bounds {
            hash: r.hash.clone(),
            prefix: None,
            start: None,
            end: Some(r.end.clone()),
        },
    };
    let hash = hash_of(bounds.hash.as_deref())?;
    bounded(key, hash, &bounds, parts).map(Some)
}

fn bounded(
    key: &ComputedKey,
    hash: String,
    bounds: &Bounds,
    parts: impl Fn(&[OrderValue]) -> Result<String, HostError>,
) -> Result<HashRangeFilter, HostError> {
    let (prefix, start, end) = (&bounds.prefix, &bounds.start, &bounds.end);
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
            start: start
                .as_deref()
                .map(&parts)
                .transpose()?
                .unwrap_or_default(),
            end: match end {
                Some(end) => parts(end)?,
                None => LAST.to_owned(),
            },
        }),
        _ => Err(bad("range takes a prefix, or a start and an end, not both")),
    }
}

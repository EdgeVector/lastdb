//! Record selection, warm-set span pages, key listing, and probes.

use super::{invalid, RecordSpan, RecordStore, SpanKey, SpanPage};
use crate::schema::types::field::{FilterUtils, HashRangeFilter};
use crate::schema::types::key_comparison::KeyComparisonContext;
use crate::schema::types::schema::DeclarativeSchemaType;
use crate::schema::types::{KeyValue, Schema, SchemaError};
use lastdb_model::record_space::{record_hash_prefix, record_space_uuid, RECORD_PREFIX};
use lastdb_model::record_value::StoredRecord;
use std::collections::HashSet;
use std::sync::Arc;

pub(super) const MIN_ROWS: usize = 16;

pub(crate) type KeyedRecord = (KeyValue, Arc<StoredRecord>);

impl RecordStore {
    pub(crate) async fn record_span_page(
        &self,
        span: &RecordSpan,
        after: Option<&str>,
        limit: usize,
    ) -> Result<SpanPage, SchemaError> {
        let start = after.map_or_else(|| span.start.clone(), |c| format!("{c}\0"));
        self.record_read_scope(async move {
            let page = self
                .reader()
                .scan_range_yielding(start.as_bytes(), span.end.as_bytes(), limit, 2)
                .await
                .map_err(|e| invalid(format!("read record keys: {e}")))?;
            let text =
                |k: Vec<u8>| String::from_utf8(k).map_err(|_| invalid("a record key is not text"));
            let mut rows = Vec::with_capacity(page.rows.len());
            let mut physicals = Vec::with_capacity(page.rows.len());
            for (raw_key, value) in page.rows {
                physicals.push(text(raw_key)?);
                rows.push(value);
            }
            let mut warm = self
                .runtime
                .warm_records(&physicals)
                .map_err(|e| invalid(format!("read record keys: {e}")))?;
            let found = match &mut warm {
                Some(r) => r.take_found(),
                None => vec![None; physicals.len()],
            };
            let warm = warm.map(Arc::new);
            let mut keys = Vec::with_capacity(physicals.len());
            for (at, ((physical, value), hit)) in
                physicals.into_iter().zip(rows).zip(found).enumerate()
            {
                let key = self.span_key(span, &physical)?;
                let range = physical
                    .get(span.base.len()..)
                    .ok_or_else(|| invalid("a record key has no range"))?
                    .to_owned();
                let (record, cold) = if let Some(cached) = hit {
                    (cached, None)
                } else {
                    let bytes = value.len();
                    (
                        Arc::new(decode(&value)?),
                        warm.as_ref().map(|w| (Arc::clone(w), at, bytes)),
                    )
                };
                keys.push(SpanKey {
                    range,
                    key,
                    record,
                    cold,
                });
            }
            Ok(SpanPage {
                keys,
                next: page.resume.map(text).transpose()?,
            })
        })
        .await
    }

    pub(crate) fn span_key(
        &self,
        span: &RecordSpan,
        physical: &str,
    ) -> Result<KeyValue, SchemaError> {
        let range = physical
            .get(span.base.len()..)
            .ok_or_else(|| invalid("a record key has no range"))?;
        Ok(KeyValue::new(
            Some(span.hash.clone()),
            Some(span.codec.api_range(range).map_err(invalid)?),
        ))
    }

    pub(crate) async fn select_records(
        &self,
        schema: &Schema,
        cmp: &KeyComparisonContext,
        filter: &HashRangeFilter,
    ) -> Result<Vec<KeyedRecord>, SchemaError> {
        use HashRangeFilter as F;
        let ranged = schema.schema_type == DeclarativeSchemaType::HashRange;
        let mk = |h: &str, r: &str| KeyValue::new(Some(h.to_owned()), ranged.then(|| r.to_owned()));
        let requested: Vec<KeyValue> = match filter {
            F::HashRangeKey { hash, range } => vec![mk(hash, range)],
            F::HashRangeKeys(keys) => keys.iter().map(|(h, r)| mk(h, r)).collect(),
            F::HashKey(hash) | F::HashRangePrefix { hash, .. } | F::HashRangeRange { hash, .. }
                if !ranged =>
            {
                vec![KeyValue::new(Some(hash.clone()), None)]
            }
            F::HashKey(_) | F::HashRangePrefix { .. } | F::HashRangeRange { .. } => {
                return Err(invalid(
                    "HashRange range selectors are read through range_rows",
                ));
            }
        };
        let mut seen = HashSet::new();
        let keys: Vec<KeyValue> = requested
            .into_iter()
            .filter(|k| seen.insert(k.clone()))
            .collect();
        let storage_keys = keys
            .iter()
            .map(|k| self.record_key(schema, k))
            .collect::<Result<Vec<_>, _>>()?;
        let mut rows: Vec<KeyedRecord> = keys
            .into_iter()
            .zip(self.read_records(&storage_keys).await?)
            .filter_map(|(k, r)| r.filter(|r| r.is_live()).map(|r| (k, r)))
            .collect();
        cmp.sort_by_key_context(&mut rows, |(k, _)| k)?;
        Ok(rows)
    }

    pub(crate) async fn list_record_keys(
        &self,
        schema: &Schema,
        comparison: &KeyComparisonContext,
        limit: usize,
        after: Option<&str>,
        hash: Option<&str>,
    ) -> Result<(Vec<(String, String)>, Option<String>, bool), SchemaError> {
        if limit == 0 {
            return Ok((Vec::new(), None, false));
        }
        let space = record_space_uuid(&schema.name);
        let base = match hash {
            Some(h) => record_hash_prefix(
                &space,
                &self
                    .primary_codec(schema)?
                    .storage_hash(&space, h)
                    .map_err(invalid)?,
            ),
            None => format!("{RECORD_PREFIX}{space}:"),
        };
        let start = match after {
            Some(c) if !c.starts_with(&base) => {
                return Err(SchemaError::InvalidCursor(
                    "cursor is not in this schema's records".into(),
                ));
            }
            Some(c) => format!("{c}\0"),
            None => base.clone(),
        };
        let end = FilterUtils::create_prefix_end(&base)?;
        let rows = self
            .reader()
            .scan_range_paged(start.as_bytes(), end.as_bytes(), limit.saturating_add(1))
            .await
            .map_err(|e| invalid(format!("list record keys: {e}")))?;
        let has_more = rows.len() > limit;
        let (mut keys, mut cursor) = (Vec::with_capacity(limit), None);
        for (key, value) in rows.into_iter().take(limit) {
            let record = decode(&value)?;
            let physical =
                String::from_utf8(key).map_err(|_| invalid("a record key is not text"))?;
            if record.is_live() {
                let k = comparison.canonical_key(record.key)?;
                keys.push((k.hash.unwrap_or_default(), k.range.unwrap_or_default()));
            }
            cursor = Some(physical);
        }
        Ok((keys, cursor.filter(|_| has_more), has_more))
    }

    pub async fn schema_may_hold_records(&self, schema: &Schema) -> Result<bool, SchemaError> {
        self.record_read_scope(async {
            let prefix = format!("{RECORD_PREFIX}{}:", record_space_uuid(&schema.name));
            let end = FilterUtils::create_prefix_end(&prefix)?;
            let rows = self
                .reader()
                .scan_range_paged(prefix.as_bytes(), end.as_bytes(), MIN_ROWS + 1)
                .await
                .map_err(|e| invalid(format!("probe records: {e}")))?;
            if rows.len() > MIN_ROWS {
                return Ok(true);
            }
            for (_, v) in &rows {
                if decode(v)?.is_live() {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .await
    }
}

pub(super) fn decode(bytes: &[u8]) -> Result<StoredRecord, SchemaError> {
    StoredRecord::decode(bytes).map_err(|e| invalid(format!("a stored record: {e}")))
}

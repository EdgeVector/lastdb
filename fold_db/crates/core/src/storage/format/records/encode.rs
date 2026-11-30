//! Record batch, inline-file, tombstone, and alternate-key KV encoding.

use super::{inv, RecordChange};
use crate::schema::types::{KeyValue, MutationType, Schema, SchemaError};
use crate::storage::disk_pack::record_warm::WrittenRecord;
use crate::storage::format::inline_files;
use crate::storage::format::metadata::{record_value_error, FileChange};
use crate::storage::format::schemas::applied_deletes;
use crate::storage::format::{
    AlternateAddress, AlternateEntry, RecordAddress, MAX_ALTERNATE_ENTRIES,
};
use crate::storage::KvMutation;
use lastdb_model::field_key_codec::FieldKeyCodec;
use lastdb_model::field_key_id::alternate_field_key_id;
use lastdb_model::record_value::InlineWrite;
use std::collections::HashSet;
use std::sync::{Arc, OnceLock};

pub(super) type EncodedBatch = (Vec<KvMutation>, Vec<FileChange>, Vec<WrittenRecord>);

/// A proof switch. An isolated copy started with `LASTDB_PROOF_SKIP_ALTERNATE_ROWS=1`
/// writes no alternate rows, as a build without the index did. The proof of the
/// index rebuild makes its damage with it. Both variables must be set.
fn skip_alternate_rows() -> bool {
    static SKIP: OnceLock<bool> = OnceLock::new();
    *SKIP.get_or_init(|| {
        crate::env_flag::var_truthy("LASTDB_ISOLATED_COPY")
            && crate::env_flag::var_truthy("LASTDB_PROOF_SKIP_ALTERNATE_ROWS")
    })
}

fn encode_alternates(
    schema: &Schema,
    changes: &[RecordChange],
    node_key: &[u8; 32],
) -> Result<Vec<KvMutation>, SchemaError> {
    let defs = schema.require_record_keys()?;
    if defs.alternates.is_empty() {
        return Ok(Vec::new());
    }
    let mut pointers = Vec::new();
    for change in changes {
        let before = change.before.as_ref().filter(|record| record.is_live());
        let after = change.after.is_live().then_some(&change.after);
        for (name, def) in &defs.alternates {
            let old = before.and_then(|record| record.alternates.get(name)?.as_ref());
            let new = after.and_then(|record| record.alternates.get(name)?.as_ref());
            if old == new {
                continue;
            }
            let field_key = alternate_field_key_id(schema, name);
            let codec = FieldKeyCodec::from_node_key(
                node_key,
                &field_key,
                def.range_profile().map_err(inv)?,
            );
            let address = |value| {
                AlternateAddress::new(&codec, &field_key, value, &change.key).map(|a| a.encoded)
            };
            if let Some(old) = old {
                pointers.push(KvMutation::delete(address(old)?));
            }
            if let Some(new) = new {
                let entry = AlternateEntry {
                    primary: change.key.key.clone(),
                    matched: new.clone(),
                };
                let bytes =
                    serde_json::to_vec(&entry).map_err(|_| inv("encode alternate entry"))?;
                pointers.push(KvMutation::put(address(new)?, bytes));
            }
            if pointers.len() > MAX_ALTERNATE_ENTRIES {
                return Err(inv("alternate change batch exceeds 4096 entries"));
            }
        }
    }
    Ok(pointers)
}

/// The index row of one alternate address of one record: its key and its value, as
/// `encode_alternates` writes them.
pub(super) fn alternate_row(
    schema: &Schema,
    name: &str,
    node_key: &[u8; 32],
    primary: &RecordAddress,
    matched: &KeyValue,
) -> Result<(String, Vec<u8>), SchemaError> {
    let def = schema
        .require_record_keys()?
        .alternates
        .get(name)
        .ok_or_else(|| inv("alternate key is not declared"))?;
    let field_key = alternate_field_key_id(schema, name);
    let codec =
        FieldKeyCodec::from_node_key(node_key, &field_key, def.range_profile().map_err(inv)?);
    let key = AlternateAddress::new(&codec, &field_key, matched, primary)?.encoded;
    let entry = AlternateEntry {
        primary: primary.key.clone(),
        matched: matched.clone(),
    };
    let value = serde_json::to_vec(&entry).map_err(|_| inv("encode alternate entry"))?;
    Ok((key, value))
}

pub(super) fn encode_batch(
    schema: &Schema,
    changes: Vec<RecordChange>,
    mutation_types: &[MutationType],
    node_key: &[u8; 32],
) -> Result<EncodedBatch, SchemaError> {
    if changes.len() != mutation_types.len() {
        return Err(inv("record batch mutation types do not match changes"));
    }
    let alternates = if skip_alternate_rows() {
        Vec::new()
    } else {
        encode_alternates(schema, &changes, node_key)?
    };
    let count = changes.len();
    let mut seen = HashSet::with_capacity(count);
    if !changes
        .iter()
        .all(|change| seen.insert(change.key.as_str()))
    {
        return Err(inv("a record batch repeats a record address"));
    }
    let mut main = Vec::with_capacity(count * 2 + alternates.len());
    let (mut files, mut written) = (Vec::with_capacity(count), Vec::with_capacity(count));
    for (change, &mutation_type) in changes.into_iter().zip(mutation_types) {
        if change.after.is_live() && change.after.key != change.key.key {
            return Err(inv("record payload differs from its bound primary address"));
        }
        let before = change.before.filter(|record| record.is_live());
        let had_inline = before.as_ref().is_some_and(|r| r.inline_file.is_some());
        let after = Arc::new(change.after);
        files.push(FileChange {
            address: change.key.clone(),
            before,
            after: Arc::clone(&after),
            write: change.file_write,
        });
        let encoded_key = change.key.encoded;
        if after.is_live() {
            match &change.inline_write {
                Some(InlineWrite::Put(file))
                    if after.inline_file.as_ref() == Some(&file.marker) =>
                {
                    main.push(inline_files::put(&encoded_key, file)?);
                }
                Some(InlineWrite::Clear) if after.inline_file.is_none() => {
                    main.push(inline_files::delete(&encoded_key));
                }
                None => {
                    if after.inline_file.is_none() && had_inline {
                        main.push(inline_files::delete(&encoded_key));
                    }
                }
                Some(_) => return Err(inv("the inline file write differs from the record marker")),
            }
            main.push(KvMutation::delete(format!("ad:{encoded_key}")));
            let value = after
                .encode_uncapped()
                .map_err(|e| record_value_error(&e))?;
            written.push(WrittenRecord::new(&encoded_key, after, &value));
            main.push(KvMutation::put(encoded_key, value));
        } else {
            let delete_marker = if mutation_type == MutationType::Purge {
                KvMutation::delete(format!("ad:{encoded_key}"))
            } else {
                applied_deletes::encode(&encoded_key, &after.stamp)?
            };
            main.extend([
                inline_files::delete(&encoded_key),
                delete_marker,
                KvMutation::delete(encoded_key),
            ]);
        }
    }
    main.extend(alternates);
    Ok((main, files, written))
}

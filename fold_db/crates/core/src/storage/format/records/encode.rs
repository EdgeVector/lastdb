//! Record batch, inline-file, and tombstone encoding.
//!
//! Alternate addresses travel inside the record value. They are not written
//! as index rows in the main database.

use super::{inv, RecordChange};
use crate::schema::types::{MutationType, SchemaError};
use crate::storage::disk_pack::record_warm::WrittenRecord;
use crate::storage::format::inline_files;
use crate::storage::format::metadata::{record_value_error, FileChange};
use crate::storage::format::schemas::applied_deletes;
use crate::storage::KvMutation;
use lastdb_model::record_value::InlineWrite;
use std::collections::HashSet;
use std::sync::Arc;

pub(super) type EncodedBatch = (Vec<KvMutation>, Vec<FileChange>, Vec<WrittenRecord>);

pub(super) fn encode_batch(
    changes: Vec<RecordChange>,
    mutation_types: &[MutationType],
) -> Result<EncodedBatch, SchemaError> {
    if changes.len() != mutation_types.len() {
        return Err(inv("record batch mutation types do not match changes"));
    }
    let count = changes.len();
    let mut seen = HashSet::with_capacity(count);
    if !changes
        .iter()
        .all(|change| seen.insert(change.key.as_str()))
    {
        return Err(inv("a record batch repeats a record address"));
    }
    let mut main = Vec::with_capacity(count * 2);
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
    Ok((main, files, written))
}

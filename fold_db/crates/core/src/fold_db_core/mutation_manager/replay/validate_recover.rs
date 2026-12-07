//! Pre-validation of recovered replay record candidates and lowered drop-window recovery.

use super::super::replace::{replacement_metadata, validate_fields};
use super::MutationManager;
use crate::schema::types::{cas::CasExpectation, Mutation, MutationType, Schema};
use crate::schema::SchemaError;
use crate::storage::format::metadata::{ReplayStamp, ReplayTarget};
use disk_format::versions::REPLAY_RECORD_HEADROOM_BYTES;
use lastdb_model::hex::sha256_hex;
use lastdb_model::portable_mutation::{Position, Stamp, StreamId};
use lastdb_model::record_replacement::{RecordReplacement, RecordTarget};
use lastdb_model::record_value::{
    encode_inline_file, inline_file_bytes, FileMarker, InlineWrite, StoredRecord, MAX_RECORD_BYTES,
};
use std::collections::BTreeMap;
use std::str::FromStr;

const MAX_REPLAY_RECORD_BYTES: usize = MAX_RECORD_BYTES + REPLAY_RECORD_HEADROOM_BYTES;
const DUMMY_STREAM_UUID: &str = "ffffffff-ffff-4fff-8fff-ffffffffffff";
const DUMMY_AUTHOR_HEX: &str = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";

impl MutationManager {
    /// Canonical SHA-256 record-address digest when `mutation` (plus optional attachment
    /// markers) is structurally valid, within replay record/inline size bounds, and
    /// field-compatible with `schema`.
    #[must_use]
    pub fn replay_recovery_record_digest(
        &self,
        schema: &Schema,
        mutation: &Mutation,
        file_marker: Option<&FileMarker>,
        inline: Option<&InlineWrite>,
    ) -> Option<String> {
        let address = self.replay_compatible_address(schema, mutation)?;
        if !self.is_valid_recovered_candidate(schema, mutation, file_marker, inline) {
            return None;
        }
        Some(sha256_hex(&address))
    }

    pub(super) fn is_valid_recovered_candidate(
        &self,
        schema: &Schema,
        mutation: &Mutation,
        file_marker: Option<&FileMarker>,
        inline: Option<&InlineWrite>,
    ) -> bool {
        if !(1..=128).contains(&mutation.uuid.len()) {
            return false;
        }
        if matches!(
            mutation.mutation_type,
            MutationType::Delete | MutationType::Purge
        ) {
            return mutation.record_fields.is_empty()
                && mutation.file.is_none()
                && file_marker.is_none()
                && mutation.metadata.is_none()
                && mutation.source_file_name.is_none()
                && mutation.file_write.is_none()
                && inline.is_none()
                && mutation.inline_write.is_none();
        }
        let inline_marker = match inline.or(mutation.inline_write.as_ref()) {
            Some(InlineWrite::Put(file)) => {
                if encode_inline_file(file).is_err() || inline_file_bytes(file).is_err() {
                    return false;
                }
                Some(file.marker.clone())
            }
            Some(InlineWrite::Clear) | None => None,
        };
        let effective_file = file_marker.or(mutation.file.as_ref());
        if effective_file.is_some_and(|fm| !fm.has_valid_hash()) {
            return false;
        }
        let Ok(record_keys) = schema.require_record_keys() else {
            return false;
        };
        let Ok(key) = Self::canonical_primary_key(schema, &mutation.key_value) else {
            return false;
        };
        let Ok(fields) = validate_fields(schema, &mutation.record_fields) else {
            return false;
        };
        let replacement = RecordReplacement {
            target: RecordTarget {
                schema: schema.name.clone(),
                key,
            },
            expected: CasExpectation::Absent,
            fields,
            metadata: replacement_metadata(mutation),
            file: effective_file.cloned(),
            inline_file: inline_marker,
        };
        if replacement.validate(record_keys).is_err() {
            return false;
        }
        let Ok(source_stream) = StreamId::from_str(DUMMY_STREAM_UUID) else {
            return false;
        };
        let stamp = Stamp {
            authored_at_ms: u64::MAX / 1_000_000,
            position: Position {
                source_stream,
                sequence: u64::MAX,
            },
        };
        let mut stored = StoredRecord::replacement(replacement, stamp, None, false);
        let author = mutation
            .writer
            .clone()
            .unwrap_or_else(|| DUMMY_AUTHOR_HEX.to_owned());
        stored.created_by = Some(author.clone());
        stored.updated_by = Some(author);
        stored
            .encode_uncapped()
            .is_ok_and(|bytes| bytes.len() <= MAX_REPLAY_RECORD_BYTES)
    }

    /// Merge one recovered replay mutation, skipping malformed or oversized member candidates
    /// rather than aborting schema floor reconciliation.
    pub(super) async fn merge_recovered_record(
        &self,
        schema: &Schema,
        address: &str,
        mutation: Mutation,
        stamp: &ReplayStamp,
    ) -> Result<(), SchemaError> {
        if !self.is_valid_recovered_candidate(schema, &mutation, None, None) {
            tracing::warn!(
                target: "fold_node::database",
                schema = %schema.name,
                "skipping malformed or oversized recovered replay record candidate"
            );
            return Ok(());
        }
        match self
            .merge_validated_record(schema, address, mutation, stamp)
            .await
        {
            Ok(()) => Ok(()),
            Err(error) if is_invalid_recovered_error(&error) => {
                tracing::warn!(
                    target: "fold_node::database",
                    schema = %schema.name,
                    %error,
                    "skipping invalid recovered replay record during schema reconciliation"
                );
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Recover skipped or floor-deleted records in `(new_drop, old_drop]` inside the active
    /// replay transaction when an out-of-order compatible schema declaration lowers `drop-winner`.
    pub async fn apply_lowered_window_recovery(
        &self,
        schema_name: &str,
        new_drop: &ReplayStamp,
        old_drop: &ReplayStamp,
        recovered: &BTreeMap<String, Vec<(ReplayStamp, Mutation)>>,
    ) -> Result<(), SchemaError> {
        if recovered.is_empty() {
            return Ok(());
        }
        let Some(target) = self.resolve_replay_schema(schema_name).await? else {
            return Ok(());
        };
        let metadata = self.db_ops.metadata();
        for entries in recovered.values() {
            if entries.is_empty() {
                continue;
            }
            let key = entries[0].1.key_value.clone();
            let Ok(address) = self.replay_record_address(&target, &key) else {
                continue;
            };
            let winner = metadata
                .replay_winner(ReplayTarget::Record(&address))
                .await?;
            match winner {
                Some(ref w) if w <= old_drop => {
                    self.prune_incompatible_record(&target, &address, key, new_drop)
                        .await?;
                }
                Some(_) => {
                    metadata
                        .clear_subslots_at_or_below(&address, old_drop)
                        .await?;
                }
                None => {}
            }
            for (rec_stamp, mutation) in entries {
                let Some(rec_addr) = self.replay_compatible_address(&target, mutation) else {
                    continue;
                };
                self.merge_recovered_record(&target, &rec_addr, mutation.clone(), rec_stamp)
                    .await?;
            }
        }
        Ok(())
    }
}

fn is_invalid_recovered_error(error: &SchemaError) -> bool {
    match error {
        SchemaError::RecordTooLarge { .. } | SchemaError::InvalidField(_) => true,
        SchemaError::InvalidData(msg) => {
            msg.starts_with("the record write is refused:")
                || msg.starts_with("a mutation requires a stable id")
                || msg.starts_with("a deletion carries keys")
                || msg.starts_with("a file clear cannot carry")
        }
        _ => false,
    }
}

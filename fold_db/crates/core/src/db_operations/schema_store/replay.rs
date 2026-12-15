//! Reserve a schema for paged removal, sweep retention tracking, and finish with a durable receipt.

use super::SchemaStore;
use crate::db_operations::record_store::RangeWalk;
use crate::schema::types::catalog_types::SchemaState;
use crate::schema::types::{Schema, SchemaError};
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{
    ReplayStamp, ReplayTarget, SchemaReplayDrop, SchemaReplayFieldWinners,
};
use crate::storage::format::schemas::*;
use lastdb_model::kind_partition::exact_prefix_bounds;
use std::sync::Arc;

pub(crate) enum SchemaDrop {
    Done,
    Ready(Option<Box<Schema>>),
}

pub(crate) fn is_compatible_schema_update(
    existing: &Schema,
    next: &Schema,
) -> Result<bool, SchemaError> {
    if super::require_compatible_schema_update(existing, next).is_err() {
        return Ok(false);
    }
    let prev: std::collections::HashMap<_, _> = super::schema_field_key_profiles(existing)?
        .into_iter()
        .collect();
    for (key, profile) in super::schema_field_key_profiles(next)? {
        if prev.get(&key).is_some_and(|stored| stored != &profile) {
            return Ok(false);
        }
    }
    Ok(true)
}

impl SchemaStore {
    pub(crate) async fn block_for_drop(
        &self,
        name: &str,
        replay: Option<&SchemaReplayDrop<'_>>,
        publish: impl FnOnce(Option<&Schema>) -> Result<(), SchemaError>,
    ) -> Result<SchemaDrop, SchemaError> {
        transaction::scope(Arc::clone(&self.runtime), async {
            let state = self.get_schema_state(name).await?;
            let schema = self.get_schema(name).await?;
            if !self.metadata.guard_schema_drop(name, replay, true).await? {
                return Ok(SchemaDrop::Done);
            }
            if state != Some(SchemaState::Blocked) {
                self.store_schema_state(name, &SchemaState::Blocked).await?;
            }
            publish(schema.as_ref())?;
            Ok(SchemaDrop::Ready(schema.map(Box::new)))
        })
        .await
    }

    pub(crate) async fn drop_reserved_schema(
        &self,
        schema_name: &str,
        replay: Option<&SchemaReplayDrop<'_>>,
        publish: impl FnOnce() -> Result<(), SchemaError>,
    ) -> Result<bool, SchemaError> {
        self.sweep_retention_tracking(schema_name).await?;
        self.finish_drop(schema_name, replay, publish).await
    }

    pub(super) async fn sweep_retention_tracking(
        &self,
        schema_name: &str,
    ) -> Result<(), SchemaError> {
        const RETENTION_SWEEP_ROWS: usize = 2_048;
        for kind in Tracking::ALL {
            let (start, end) = exact_prefix_bounds(&kind.prefix(schema_name));
            let mut walk = RangeWalk::new(start.as_bytes(), end.as_bytes(), RETENTION_SWEEP_ROWS);
            while let Some((start, end, asked)) = walk.request() {
                let scan = match self
                    .schema_states_store
                    .scan_range_yielding(&start, &end, asked, 1)
                    .await
                    .map_err(SchemaError::from)
                {
                    Ok(scan) => scan,
                    Err(SchemaError::ReadResourceLimit { .. }) if walk.read_too_big() => continue,
                    Err(error) => return Err(error),
                };
                let count = scan.rows.len();
                let keys: Vec<(String, u64)> = scan
                    .rows
                    .into_iter()
                    .map(|(k, v)| {
                        let key = String::from_utf8(k)
                            .map_err(|e| SchemaError::InvalidData(e.to_string()))?;
                        Ok((key, v.len() as u64))
                    })
                    .collect::<Result<_, SchemaError>>()?;
                if !keys.is_empty() {
                    self.format
                        .delete_states(vec![StateDelete::Trimmed {
                            schema: schema_name,
                            kind,
                            keys,
                        }])
                        .await?;
                }
                walk.finish_yield(count, scan.resume.as_deref());
            }
        }
        Ok(())
    }

    async fn finish_drop(
        &self,
        name: &str,
        replay: Option<&SchemaReplayDrop<'_>>,
        publish: impl FnOnce() -> Result<(), SchemaError>,
    ) -> Result<bool, SchemaError> {
        transaction::scope(Arc::clone(&self.runtime), async {
            if !self.metadata.guard_schema_drop(name, replay, false).await? {
                return Ok(false);
            }
            let existed = self.get_schema(name).await?.is_some();
            self.format.delete_schema(name).await?;
            self.format
                .delete_states(vec![
                    StateDelete::Key {
                        schema: name,
                        kind: StateKey::State,
                    },
                    StateDelete::Key {
                        schema: name,
                        kind: StateKey::Policy,
                    },
                ])
                .await?;
            self.metadata.clear_schema_field_winners(name).await?;
            if let Some(replay) = replay {
                self.metadata
                    .finish_schema_drop(name, replay.id, replay.digest)
                    .await?;
            } else if existed {
                self.capture_local_change(name, None, None).await?;
            }
            publish()?;
            Ok(existed)
        })
        .await
    }

    pub(crate) async fn pending_drop_intent(
        &self,
        name: &str,
    ) -> Result<Option<([u8; 32], [u8; 32])>, SchemaError> {
        transaction::scope(
            Arc::clone(&self.runtime),
            self.metadata.pending_schema_drop_intent(name),
        )
        .await
    }

    pub(crate) async fn replay_receipt_exists(
        &self,
        id: &[u8; 32],
        digest: &[u8; 32],
    ) -> Result<bool, SchemaError> {
        transaction::scope(
            Arc::clone(&self.runtime),
            self.metadata.replay_receipt_exists(id, digest),
        )
        .await
    }

    pub(crate) async fn finish_interrupted_drop(
        &self,
        name: &str,
        intent: Option<([u8; 32], [u8; 32])>,
        publish: impl FnOnce() -> Result<(), SchemaError>,
    ) -> Result<(), SchemaError> {
        self.sweep_retention_tracking(name).await?;
        transaction::scope(Arc::clone(&self.runtime), async {
            if self.get_schema_state(name).await? != Some(SchemaState::Blocked) && intent.is_none()
            {
                return Ok(());
            }
            let existed = self.get_schema(name).await?.is_some();
            self.format.delete_schema(name).await?;
            self.format
                .delete_states(vec![
                    StateDelete::Key {
                        schema: name,
                        kind: StateKey::State,
                    },
                    StateDelete::Key {
                        schema: name,
                        kind: StateKey::Policy,
                    },
                ])
                .await?;
            self.metadata.clear_schema_field_winners(name).await?;
            if let Some((id, digest)) = intent {
                self.metadata.finish_schema_drop(name, &id, &digest).await?;
            } else if existed {
                self.capture_local_change(name, None, None).await?;
            }
            publish()
        })
        .await
    }

    /// Replace an installed schema inside an active replay transaction after
    /// pruning fields, marks, or metadata whose provenance sits at or below a
    /// rising schema fence.
    pub(crate) async fn replace_reconciled_schema(
        &self,
        schema_name: &str,
        schema: &Schema,
    ) -> Result<(), SchemaError> {
        if !crate::storage::disk_backup::accepted::is_replaying(&self.runtime) {
            return Err(SchemaError::InvalidData(
                "schema fence reconciliation requires a replay transaction".into(),
            ));
        }
        transaction::scope(
            Arc::clone(&self.runtime),
            Box::pin(async move {
                schema
                    .validate_definition()
                    .map_err(SchemaError::InvalidData)?;
                if self.get_schema_state(schema_name).await? == Some(SchemaState::Blocked) {
                    return Err(SchemaError::Blocked("schema removal is in progress".into()));
                }
                let input = schema_input(schema_name, schema)?;
                self.format.put_schema(input).await?;
                Ok(())
            }),
        )
        .await
    }

    pub(super) async fn stage_local_field_winners(
        &self,
        schema: &str,
        definition: Option<&Schema>,
        previous_schema: Option<&Schema>,
        stamp: &ReplayStamp,
    ) -> Result<(), SchemaError> {
        let Some(definition) = definition else {
            self.metadata
                .stage_replay_schema_epoch(schema, None)
                .await?;
            return self.metadata.clear_schema_field_winners(schema).await;
        };
        let fence = self.metadata.replay_schema_fence(schema).await?;
        let drop_winner = self.metadata.replay_drop_winner(schema).await?;
        if fence.is_some() != drop_winner.is_some() {
            return Err(SchemaError::InvalidData(
                "schema drop winner and schema fence rows are inconsistent".into(),
            ));
        }
        let next = if previous_schema.is_none() {
            if self
                .metadata
                .replay_schema_field_winners(schema)
                .await?
                .is_some()
            {
                return Err(SchemaError::InvalidData(
                    "schema field provenance exists without a prior schema".into(),
                ));
            }
            self.metadata
                .stage_replay_schema_epoch(schema, Some(stamp))
                .await?;
            self.metadata
                .stage_replay_schema_declarations(schema, std::iter::once(stamp), fence.as_ref())
                .await?;
            SchemaReplayFieldWinners::from_schema(definition, stamp)
        } else {
            let stored_winner = self
                .metadata
                .replay_winner(ReplayTarget::Schema(schema))
                .await?;
            let prev_epoch = self.metadata.replay_schema_epoch(schema).await?;
            let prev_fields = self
                .metadata
                .replay_schema_field_winners(schema)
                .await?
                .ok_or_else(|| {
                    SchemaError::InvalidData("missing schema field provenance row".into())
                })?;
            let previous_schema = previous_schema.ok_or_else(|| {
                SchemaError::InvalidData("missing prior schema for provenance update".into())
            })?;
            prev_fields.validate_for_schema(previous_schema)?;
            let epoch = prev_epoch
                .as_ref()
                .or(stored_winner.as_ref())
                .map_or(stamp, |prev| prev.min(stamp));
            if prev_epoch.as_ref() != Some(epoch) {
                self.metadata
                    .stage_replay_schema_epoch(schema, Some(epoch))
                    .await?;
            }
            let zero = ReplayStamp {
                ordering_ms: 0,
                writer_key: String::new(),
                writer_device: String::new(),
                writer_seq: 0,
                extra: disk_format::dto_store::UnknownMembers::new(),
            };
            let mut seeds = prev_fields.stamps_above(fence.as_ref().unwrap_or(&zero));
            seeds.insert(stamp.clone());
            if let Some(prev) = &stored_winner {
                seeds.insert(prev.clone());
            }
            if let Some(ep) = &prev_epoch {
                seeds.insert(ep.clone());
            }
            self.metadata
                .stage_replay_schema_declarations(schema, &seeds, fence.as_ref())
                .await?;
            prev_fields.advance_local(definition, stamp)
        };
        self.metadata
            .stage_replay_schema_field_winners(schema, &next)
            .await
    }
}

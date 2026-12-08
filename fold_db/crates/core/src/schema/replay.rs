//! Schema replay compatibility, fenced merging, alternate-key index maintenance, and identity stamping.

use super::{require_explicit_record_keys, Schema, SchemaCore, SchemaError, SchemaState};
use crate::db_operations::schema_store::{
    is_compatible_schema_update, merge_replay_schemas, prune_fenced_schema,
    replay_field_winners_for, resolve_fenced_merge,
};
use crate::db_operations::AlternateIndexReport;
use crate::storage::disk_pack::transaction;
use crate::storage::format::metadata::{ReplayStamp, SchemaReplayFieldWinners};
use ::schema_types::IdentityRecompute;

impl SchemaCore {
    pub async fn replay_receipt_exists(
        &self,
        receipt_id: &[u8; 32],
        digest: &[u8; 32],
    ) -> Result<bool, SchemaError> {
        self.db_ops
            .schemas()
            .replay_receipt_exists(receipt_id, digest)
            .await
    }

    pub fn prepare_replay_schema(schema: &mut Schema) -> Result<(), SchemaError> {
        require_explicit_record_keys(schema)?;
        schema.validate()?;
        schema.ensure_field_hashes();
        Ok(())
    }

    pub fn is_compatible_update(existing: &Schema, next: &Schema) -> Result<bool, SchemaError> {
        let mut existing = existing.clone();
        let mut next = next.clone();
        existing.ensure_field_hashes();
        next.ensure_field_hashes();
        is_compatible_schema_update(&existing, &next)
    }

    /// Build per-field replay provenance for a freshly installed remote schema.
    #[must_use]
    pub fn replay_field_winners_for(
        schema: &Schema,
        stamp: &ReplayStamp,
    ) -> SchemaReplayFieldWinners {
        replay_field_winners_for(schema, stamp)
    }

    /// Merge `stored` and `incoming` symmetrically under the additive superset
    /// rule with per-field replay provenance, returning `Ok(None)` when their
    /// immutable core or overlapping fields genuinely conflict.
    pub fn merge_replay_update(
        stored: &Schema,
        incoming: &Schema,
        stored_winner: Option<&ReplayStamp>,
        stored_fields: &SchemaReplayFieldWinners,
        incoming_stamp: &ReplayStamp,
    ) -> Result<Option<(Schema, SchemaReplayFieldWinners)>, SchemaError> {
        let mut stored = stored.clone();
        let mut incoming = incoming.clone();
        stored.ensure_field_hashes();
        incoming.ensure_field_hashes();
        merge_replay_schemas(
            &stored,
            &incoming,
            stored_winner,
            stored_fields,
            incoming_stamp,
        )
    }

    /// Resolve a conflict between `stored` and `incoming` when every conflicting
    /// field, type, description, or key profile in `stored` came from declarations
    /// strictly older than both `stored_winner` and `incoming_stamp`.
    pub fn resolve_fenced_merge(
        stored: &Schema,
        incoming: &Schema,
        stored_winner: Option<&ReplayStamp>,
        stored_fields: &SchemaReplayFieldWinners,
        incoming_stamp: &ReplayStamp,
    ) -> Result<Option<(Schema, SchemaReplayFieldWinners, ReplayStamp)>, SchemaError> {
        let mut stored = stored.clone();
        let mut incoming = incoming.clone();
        stored.ensure_field_hashes();
        incoming.ensure_field_hashes();
        resolve_fenced_merge(
            &stored,
            &incoming,
            stored_winner,
            stored_fields,
            incoming_stamp,
        )
    }

    /// Prune fields, marks, metadata, and purpose in `stored` whose provenance
    /// sits at or below `fence`, returning `Ok(None)` when nothing changed.
    pub fn prune_fenced_update(
        stored: &Schema,
        stored_winner: Option<&ReplayStamp>,
        stored_fields: &SchemaReplayFieldWinners,
        fence: &ReplayStamp,
    ) -> Result<Option<(Schema, SchemaReplayFieldWinners)>, SchemaError> {
        let mut stored = stored.clone();
        stored.ensure_field_hashes();
        prune_fenced_schema(&stored, stored_winner, stored_fields, fence)
    }

    /// Persist a fence-reconciled schema inside an active replay transaction,
    /// scheduling alternate-key removals or promoted fills and updating the
    /// in-memory catalog on commit.
    pub async fn replace_reconciled_schema(&self, mut schema: Schema) -> Result<(), SchemaError> {
        require_explicit_record_keys(&schema)?;
        schema.validate()?;
        schema.ensure_field_hashes();
        transaction::scope(self.db_ops.native_runtime(), async {
            let existing = self.db_ops.schemas().get_schema(&schema.name).await?;
            stamp_identity_for_load(&mut schema, existing.as_ref());
            let name = schema.name.clone();
            self.db_ops
                .schemas()
                .replace_reconciled_schema(&name, &schema)
                .await?;
            if let Some(stored) = &existing {
                self.db_ops
                    .records()
                    .stage_key_changes(stored, &schema)
                    .await?;
            }
            let state = match self.db_ops.schemas().get_schema_state(&name).await? {
                Some(st) => st,
                None => self.get_schema_and_state(&name)?.1,
            };
            self.publish_catalog(name, Some(schema), state)
        })
        .await
    }

    /// Check (`rebuild` false) or rebuild the alternate-key index rows of one
    /// installed schema from its records. No schema drop runs meanwhile, so a
    /// rebuild writes no row for a schema whose rows a drop released.
    pub async fn alternate_index(
        &self,
        schema_name: &str,
        rebuild: bool,
    ) -> Result<AlternateIndexReport, SchemaError> {
        let _drop = self.drops.lock().await;
        let Some((schema, state)) = self.schema_and_state(schema_name)? else {
            return Err(SchemaError::InvalidData(format!(
                "Schema '{schema_name}' not found"
            )));
        };
        if state == SchemaState::Blocked {
            return Err(SchemaError::Blocked(format!(
                "Schema '{schema_name}' is blocked by a drop"
            )));
        }
        let records = self.db_ops.records();
        if rebuild {
            records.rebuild_alternate_index(&schema).await
        } else {
            records.check_alternate_index(&schema).await
        }
    }

    /// The installed schemas that declare alternate keys, by name.
    pub fn schemas_with_alternate_keys(&self) -> Result<Vec<String>, SchemaError> {
        let mut names: Vec<String> = self
            .get_schemas_with_states()?
            .into_iter()
            .filter(|s| s.state != SchemaState::Blocked)
            .filter(|s| {
                s.schema
                    .record_keys
                    .as_ref()
                    .is_some_and(|keys| !keys.alternates.is_empty())
            })
            .map(|s| s.schema.name.clone())
            .collect();
        names.sort();
        Ok(names)
    }
}

pub(super) fn stamp_identity_for_load(schema: &mut Schema, existing: Option<&Schema>) {
    if let IdentityRecompute::RefusedDowngrade { stored, binary } =
        schema.recompute_identity_hash_unless_newer()
    {
        tracing::warn!(
            schema = %schema.name, stored_algo_version = stored, binary_algo_version = binary,
            identity_hash = %schema.identity_hash.as_deref().unwrap_or("<none>"),
            "refusing to downgrade schema identity minted by a newer algorithm",
        );
    }
    if let Some((s, stored)) = existing.and_then(|s| {
        ::schema_types::refuses_identity_downgrade(
            s.identity_hash.as_deref(),
            s.identity_hash_algo_version,
        )
        .map(|v| (s, v))
    }) {
        schema.identity_hash.clone_from(&s.identity_hash);
        schema.identity_hash_algo_version = s.identity_hash_algo_version;
        tracing::warn!(
            schema = %schema.name, stored_algo_version = stored,
            binary_algo_version = ::schema_types::IDENTITY_HASH_ALGO_VERSION,
            "refusing to overwrite a stored schema identity minted by a newer algorithm",
        );
    }
}

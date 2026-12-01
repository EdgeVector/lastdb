//! FoldDB Core — embedded database coordinator, file readers, and lifecycle.

use lastdb_model::record_space::record_space_uuid;
use lastdb_model::record_value::StoredRecord;
use std::sync::Arc;
use tracing::info;

use crate::db_operations::{DbOperations, SchemaRecordKey, SchemaRecordKeysReport};
use crate::error::FoldDbError;
use crate::schema::{types::KeyValue, types::Schema, types::SchemaError, SchemaCore};
use crate::storage::StorageError;
use alt_keys::AlternateKeyStatus;
use schema_types::alternate_key_recipe::AlternateKeySet;

pub mod factory {
    //! Native local FoldDB construction and at-rest encryption binding.

    use crate::crypto::E2eKeys;
    use crate::db_operations::DbOperations;
    use crate::error::{FoldDbError, FoldDbResult};
    use crate::fold_db_core::FoldDB;
    use crate::security::Ed25519KeyPair;
    use crate::storage::{
        config::DatabaseConfig, disk_backup::accepted, disk_pack::PackNamespacedStore,
    };
    use std::sync::Arc;

    /// Local construction inputs.
    #[derive(Default)]
    pub struct FoldDbOptions {
        /// Capture the accepted publication stream for an owned database.
        pub capture_accepted: bool,
        /// The author of the captured writes. A store that captures needs it:
        /// each captured write is signed, when it commits, as the next entry of
        /// the author's device stream.
        pub capture_author: Option<Arc<dyn accepted::CaptureAuthor>>,
    }

    /// Creates a fully initialized FoldDB instance based on the database configuration.
    pub async fn create_fold_db_with_options(
        config: &DatabaseConfig,
        e2e_keys: &E2eKeys,
        signer: &Ed25519KeyPair,
        mut options: FoldDbOptions,
    ) -> FoldDbResult<Arc<FoldDB>> {
        if options.capture_accepted && options.capture_author.is_none() {
            return Err(FoldDbError::Config(
                "a store that captures its writes needs the author that signs them".into(),
            ));
        }
        if !options.capture_accepted && options.capture_author.is_some() {
            return Err(FoldDbError::Config(
                "capture_author cannot be supplied when capture_accepted is false".into(),
            ));
        }
        if !options.capture_accepted && accepted::has_spool(&config.path)? {
            return Err(FoldDbError::Config(
                "refusing to open a store with an accepted spool without capture_accepted".into(),
            ));
        }
        let key = e2e_keys.encryption_key();
        let store =
            PackNamespacedStore::open_keyed(&config.path, Some(&key), options.capture_accepted)?;
        let writer_id = signer.public_key_base64();
        let db_ops = DbOperations::from_namespaced_store_with_content_and_field_keys(
            store,
            key,
            writer_id.clone(),
        )
        .await
        .map_err(|e| FoldDbError::Config(e.to_string()))?;
        if let Some(author) = options.capture_author.take() {
            db_ops
                .native_runtime()
                .name_capture_author(author)
                .map_err(|e| FoldDbError::Config(e.to_string()))?;
            // Writes that an older build left unsigned in the spool stop the open. A spool with
            // nothing unsent holds none: that is also the store of another device's snapshot
            // before it is adopted, which names this device's stream in a head row and has no
            // chain row for it. It opens, and it signs nothing until the adopt gives it its stream.
            let spool = db_ops.native_runtime().accepted_status();
            if spool.head > spool.acked {
                db_ops
                    .metadata()
                    .require_signed_spool(&writer_id)
                    .await
                    .map_err(FoldDbError::Config)?;
            }
        }
        let fold_db = FoldDB::initialize(Arc::new(db_ops), writer_id)
            .await
            .map_err(|e| map_boot_decrypt_error(e.to_string()))?;
        Ok(Arc::new(fold_db))
    }

    fn map_boot_decrypt_error(msg: String) -> FoldDbError {
        let lower = msg.to_ascii_lowercase();
        let decrypt_fail = [
            "aead",
            "aes-gcm",
            "decrypt",
            "wrong encryption key",
            "wrong master key",
            "encryption error",
            "key mismatch",
            "undecryptable",
        ]
        .iter()
        .any(|pat| lower.contains(pat));
        if decrypt_fail {
            FoldDbError::Database(format!(
                "cannot decrypt existing store — wrong master key or incompatible build; \
                 refusing to start fresh: {msg}"
            ))
        } else {
            FoldDbError::Config(msg)
        }
    }
}

pub mod alt_keys;
pub mod file_paths;
pub mod key_fill;
pub mod mutation_manager;
pub mod query;

pub use mutation_manager::MutationManager;
pub use query::QueryExecutor;

pub struct FoldDB {
    pub(crate) schema_manager: Arc<SchemaCore>,
    pub(crate) db_ops: Arc<DbOperations>,
    pub(crate) query_executor: QueryExecutor,
    pub(crate) mutation_manager: Arc<MutationManager>,
    pub(crate) alt_keys: Arc<alt_keys::AltKeys>,
}

impl FoldDB {
    pub(crate) async fn initialize(
        db_ops: Arc<DbOperations>,
        writer_id: String,
    ) -> Result<Self, StorageError> {
        let schema_manager = Arc::new(
            SchemaCore::new(Arc::clone(&db_ops))
                .await
                .map_err(|e| StorageError::IoError(std::io::Error::other(e.to_string())))?,
        );
        db_ops.native_runtime().begin_serving();
        let alt_keys = alt_keys::AltKeys::open(&db_ops).await;
        alt_keys::spawn(&alt_keys, &db_ops, &schema_manager);
        key_fill::spawn(&db_ops, &schema_manager).await;
        let query_executor = QueryExecutor::new(&db_ops, Arc::clone(&schema_manager), &alt_keys);
        info!("Created QueryExecutor for query operations");
        db_ops
            .metadata()
            .author_clock(&writer_id)
            .await
            .map_err(|e| {
                StorageError::BackendError(format!(
                    "failed to load mutation author clock at boot: {e}"
                ))
            })?;
        let mutation_manager = Arc::new(MutationManager::new(
            Arc::clone(&db_ops),
            Arc::clone(&schema_manager),
            writer_id,
        ));
        info!("Created MutationManager for mutation operations");
        info!(target: "fold_node::database", "native writes complete on disk before acknowledgment");
        Ok(Self {
            schema_manager,
            db_ops,
            query_executor,
            mutation_manager,
            alt_keys,
        })
    }

    pub fn db_ops(&self) -> &Arc<DbOperations> {
        &self.db_ops
    }

    /// The folder that holds this store on disk.
    pub fn folder(&self) -> Option<std::path::PathBuf> {
        self.db_ops.native_runtime().folder()
    }

    pub fn query_executor(&self) -> &QueryExecutor {
        &self.query_executor
    }

    pub fn schema_manager(&self) -> Arc<SchemaCore> {
        Arc::clone(&self.schema_manager)
    }

    pub fn mutation_manager(&self) -> &MutationManager {
        &self.mutation_manager
    }

    pub async fn absent_erase_targets(
        &self,
        schema_name: &str,
        keys: &[KeyValue],
    ) -> Result<Vec<KeyValue>, SchemaError> {
        let schema = self.schema_manager.require_schema_metadata(schema_name)?;
        let store = self.db_ops.records();
        let rks = keys
            .iter()
            .map(|k| store.record_key(&schema, k))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(keys
            .iter()
            .zip(store.read_records(&rks).await?)
            .filter(|(_, r)| !r.as_deref().is_some_and(StoredRecord::is_live))
            .map(|(k, _)| k.clone())
            .collect())
    }

    /// Replace the alternate keys this device declares for one schema. See
    /// [`alt_keys`].
    pub async fn declare_alternate_keys(
        &self,
        set: &AlternateKeySet,
    ) -> Result<Vec<AlternateKeyStatus>, SchemaError> {
        let schema = self.sidecar_schema(&set.schema).await?;
        self.alt_keys.declare(&schema, set).await
    }

    /// The alternate keys this device declares for one schema, with their state.
    pub async fn alternate_key_status(
        &self,
        schema: &str,
    ) -> Result<Vec<AlternateKeyStatus>, SchemaError> {
        let schema = self.sidecar_schema(schema).await?;
        Ok(self.alt_keys.status(&schema.name))
    }

    /// Wait, for at most two seconds, until every alternate key this device declares is built
    /// and holds every change of the store. `Ok(true)` at once when it declares none. A node
    /// calls it after a snapshot took the place of the store, before it serves: the sidecar
    /// was derived from the old store, and LastDB builds it again from the new one.
    pub async fn alternate_keys_caught_up(&self) -> Result<bool, SchemaError> {
        if self.alt_keys.declares_none() {
            return Ok(true);
        }
        let head = self.db_ops.changes_after(0, 0, &[]).await?;
        let reached = self
            .alt_keys
            .wait_caught_up(&head.id, head.head)
            .await
            .is_ok();
        Ok(reached && !self.alt_keys.building())
    }

    async fn sidecar_schema(&self, name: &str) -> Result<Schema, SchemaError> {
        self.schema_manager
            .resolve_schema(name)
            .await?
            .ok_or_else(|| SchemaError::NotFound(format!("schema not found: {name}")))
    }

    pub async fn shutdown(&self) -> Result<(), StorageError> {
        info!(target: "fold_node::database", "Shutting down FoldDB: flushing storage");
        self.alt_keys.stop().await;
        self.db_ops.records().key_fills().stop().await;
        self.flush().await?;
        // A stopped home holds no commit log: its logged commits are sealed into a run.
        self.db_ops.native_runtime().close_commit_log().await
    }

    pub async fn flush(&self) -> Result<(), StorageError> {
        self.db_ops
            .flush()
            .await
            .map_err(|e| StorageError::IoError(std::io::Error::other(e.to_string())))
    }

    pub async fn list_schema_record_keys(
        &self,
        requested: &str,
        schema_id: &str,
        limit: usize,
        cursor: Option<&str>,
        hash_filter: Option<&str>,
    ) -> Result<SchemaRecordKeysReport, FoldDbError> {
        self.db_ops
            .read_scope()
            .await
            .map_err(SchemaError::from)?
            .run_result(async {
                let Some(schema) = self.schema_manager.resolve_schema(schema_id).await? else {
                    return Err(SchemaError::NotFound(format!(
                        "schema not found: {schema_id}"
                    )));
                };
                self.schema_manager.require_queryable_schema(&schema.name)?;
                crate::schema::require_logical_layout(&schema.schema_type)?;
                let key_definition = schema.require_record_keys()?.primary.clone();
                let records = self.db_ops.records();
                let ctx = records.key_comparison_context(&schema)?;
                let (pairs, next_cursor, has_more) = records
                    .list_record_keys(&schema, &ctx, limit, cursor, hash_filter)
                    .await?;
                Ok(SchemaRecordKeysReport {
                    schema: requested.to_string(),
                    schema_id: schema.name.clone(),
                    key_definition,
                    hash_filter: hash_filter.map(str::to_owned),
                    field_key: record_space_uuid(&schema.name),
                    keys: pairs
                        .into_iter()
                        .map(|(hash, range)| SchemaRecordKey { hash, range })
                        .collect(),
                    next_cursor,
                    has_more,
                    truncated: has_more,
                })
            })
            .await
            .map_err(FoldDbError::Schema)
    }

    async fn read_file_record(
        &self,
        schema_name: &str,
        key: &KeyValue,
    ) -> Result<(String, Option<Arc<StoredRecord>>), FoldDbError> {
        let schema = self.schema_manager.require_schema_metadata(schema_name)?;
        let records = self.db_ops.records();
        let rk = records.record_key(&schema, key)?;
        let rec = records
            .read_records(std::slice::from_ref(&rk))
            .await?
            .pop()
            .flatten();
        Ok((rk, rec))
    }
}

//! Records in the schemas a setup declared.
//!
//! `put`, `get`, `list`, and both reads ask `setup::require` first. That
//! refuses `lastdb:core:pairing` and any other reserved core namespace, and
//! any schema this database's setup did not declare. The grant is those
//! names, never `"*"`. Writes replace the whole record. A file-backed record
//! is keyed by the content hash of its original, and that original is sealed
//! into the store before the call returns.

use std::collections::HashMap;
use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;
use fold_db::record_replacement::RecordTarget;
use fold_db::record_value::stamp_revision;
use fold_db::schema::types::field::HashRangeFilter;
use fold_db::schema::types::{CasExpectation, KeyValue, Mutation, MutationType};
use serde_json::Value;

use super::setup;
use super::social_file;
use super::Node;

const LIST_CAP: usize = 4096;
const PAGE: usize = 256;
const MAX_RECORD_JSON_BYTES: usize = fold_db::record_value::MAX_RECORD_BYTES * 2;

/// One primary key.
pub struct SocialAddress {
    pub hash: String,
    pub range: Option<String>,
}

/// Bytes the caller already holds. The path never enters the home.
pub struct SocialBytes<'a> {
    pub name: Option<&'a str>,
    pub media_type: Option<&'a str>,
    pub bytes: &'a [u8],
}

/// A complete record write. A replacement sends every field, with no merge.
pub struct SocialWrite<'a> {
    pub database: &'a str,
    pub schema: &'a str,
    pub hash: &'a str,
    pub range: Option<&'a str>,
    pub record_json: &'a str,
    pub file: Option<SocialBytes<'a>>,
    pub inline: Option<SocialBytes<'a>>,
}

/// One live record.
pub struct SocialRecord {
    pub hash: String,
    pub range: Option<String>,
    pub revision: String,
    pub record_json: String,
}

impl Node {
    /// Write one record. Returns its revision.
    ///
    /// # Errors
    ///
    /// The schema was not declared for this database, the key does not match
    /// the schema, a file's content hash is not the key, or the write was refused.
    pub fn put_record(&self, write: SocialWrite<'_>) -> Result<String, String> {
        self.with_host(|host| self.runtime().block_on(put(host, write)))
    }

    /// The live record at this key, or none.
    ///
    /// # Errors
    ///
    /// The schema was not declared for this database, or the read was refused.
    pub fn get_record(
        &self,
        database: &str,
        schema: &str,
        hash: &str,
        range: Option<&str>,
    ) -> Result<Option<SocialRecord>, String> {
        self.with_host(|host| {
            self.runtime()
                .block_on(get(host, database, schema, hash, range))
        })
    }

    /// Delete the live record at this key, the owner's delete. Returns false
    /// when the key holds no live record. A record a member's proposal wrote
    /// is deleted the same way: the owner decides what its database keeps.
    ///
    /// # Errors
    ///
    /// The schema was not declared for this database, the record changed
    /// during the delete, or the write was refused.
    pub fn delete_record(
        &self,
        database: &str,
        schema: &str,
        hash: &str,
        range: Option<&str>,
    ) -> Result<bool, String> {
        self.with_host(|host| {
            self.runtime()
                .block_on(delete(host, database, schema, hash, range))
        })
    }

    /// Primary keys of `schema`, up to 4096. This is the key list, not a
    /// field filter.
    ///
    /// # Errors
    ///
    /// The schema was not declared for this database, or it holds more than 4096 keys.
    pub fn list_records(&self, database: &str, schema: &str) -> Result<Vec<SocialAddress>, String> {
        self.with_host(|host| self.runtime().block_on(list(host, database, schema)))
    }

    /// Original bytes of a file-backed record.
    ///
    /// # Errors
    ///
    /// The schema was not declared for this database, or this node does not
    /// hold the original.
    pub fn read_original(
        &self,
        database: &str,
        schema: &str,
        hash: &str,
        range: Option<&str>,
    ) -> Result<Vec<u8>, String> {
        self.with_host(|host| {
            self.runtime().block_on(async {
                let store = opened(host, database, schema).await?;
                let key = address(&store, schema, hash, range).await?;
                social_file::read_original(&store, schema, &key).await
            })
        })
    }

    /// Thumbnail bytes, or none when the record has no inline file.
    ///
    /// # Errors
    ///
    /// The schema was not declared for this database, or the inline file is
    /// unreadable.
    pub fn read_inline(
        &self,
        database: &str,
        schema: &str,
        hash: &str,
        range: Option<&str>,
    ) -> Result<Option<Vec<u8>>, String> {
        self.with_host(|host| {
            self.runtime().block_on(async {
                let store = opened(host, database, schema).await?;
                let key = address(&store, schema, hash, range).await?;
                social_file::read_inline(&store, schema, &key).await
            })
        })
    }
}

async fn put(host: &crate::host::Host, write: SocialWrite<'_>) -> Result<String, String> {
    let store = opened(host, write.database, write.schema).await?;
    let key = address(&store, write.schema, write.hash, write.range).await?;
    if let Some(file) = &write.file {
        if social_file::content_hash(file.bytes) != write.hash.to_ascii_lowercase() {
            return Err("a file-backed record is keyed by the content hash of its original".into());
        }
    }
    let mut mutation = mutation(&store, write.schema, &key, write.record_json).await?;
    attach(&store, &mut mutation, &write)?;
    store
        .mutation_manager()
        .write_mutations_receipt(vec![mutation])
        .await
        .map_err(|error| error.to_string())?;
    crate::log_sync::note_write(&host.home, write.database);
    let found = read_live(&store, write.schema, &key).await?;
    found
        .map(|record| record.revision)
        .ok_or_else(|| "the record did not commit".to_owned())
}

fn attach(store: &FoldDB, mutation: &mut Mutation, write: &SocialWrite<'_>) -> Result<(), String> {
    if let Some(file) = &write.file {
        social_file::attach_original(
            store,
            mutation,
            file.name.map(str::to_owned),
            file.media_type.map(str::to_owned),
            file.bytes,
        )?;
    }
    if let Some(inline) = &write.inline {
        social_file::attach_inline(
            mutation,
            inline.name.map(str::to_owned),
            inline.media_type.map(str::to_owned),
            inline.bytes,
        )?;
    }
    Ok(())
}

async fn get(
    host: &crate::host::Host,
    database: &str,
    schema: &str,
    hash: &str,
    range: Option<&str>,
) -> Result<Option<SocialRecord>, String> {
    let store = opened(host, database, schema).await?;
    let key = address(&store, schema, hash, range).await?;
    read_live(&store, schema, &key).await
}

async fn delete(
    host: &crate::host::Host,
    database: &str,
    schema: &str,
    hash: &str,
    range: Option<&str>,
) -> Result<bool, String> {
    let store = opened(host, database, schema).await?;
    let key = address(&store, schema, hash, range).await?;
    let Some(live) = read_live(&store, schema, &key).await? else {
        return Ok(false);
    };
    let mutation = Mutation::with_uuid(
        uuid::Uuid::new_v4().to_string(),
        RecordTarget {
            schema: schema.to_owned(),
            key,
        },
        HashMap::new(),
        MutationType::Delete,
        CasExpectation::Revision {
            revision: live.revision,
        },
    );
    store
        .mutation_manager()
        .write_mutations_receipt(vec![mutation])
        .await
        .map_err(|error| error.to_string())?;
    crate::log_sync::note_write(&host.home, database);
    Ok(true)
}

async fn list(
    host: &crate::host::Host,
    database: &str,
    schema: &str,
) -> Result<Vec<SocialAddress>, String> {
    let store = setup::open_store(host, database)?;
    setup::require(&store, schema).await?;
    let mut keys = Vec::new();
    let mut cursor = None;
    loop {
        let report = store
            .list_schema_record_keys(schema, schema, PAGE, cursor.as_deref(), None)
            .await
            .map_err(|error| error.to_string())?;
        for key in report.keys {
            if keys.len() == LIST_CAP {
                return Err(format!(
                    "{schema} holds more than {LIST_CAP} keys; read it by key"
                ));
            }
            keys.push(SocialAddress {
                hash: key.hash,
                range: Some(key.range).filter(|range| !range.is_empty()),
            });
        }
        if !report.has_more || report.next_cursor.is_none() {
            return Ok(keys);
        }
        cursor = report.next_cursor;
    }
}

async fn opened(
    host: &crate::host::Host,
    database: &str,
    schema: &str,
) -> Result<Arc<FoldDB>, String> {
    let store = setup::open_store(host, database)?;
    setup::require(&store, schema).await?;
    Ok(store)
}

async fn address(
    store: &FoldDB,
    schema: &str,
    hash: &str,
    range: Option<&str>,
) -> Result<KeyValue, String> {
    require_key(hash)?;
    if let Some(range) = range {
        require_key(range)?;
    }
    let loaded = store
        .schema_manager()
        .resolve_schema(schema)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("{schema} is not declared in this database"))?;
    loaded
        .require_record_keys()
        .map_err(|error| error.to_string())?
        .primary
        .validate_coordinates(Some(hash), range)?;
    Ok(KeyValue::new(
        Some(hash.to_owned()),
        range.map(str::to_owned),
    ))
}

fn require_key(key: &str) -> Result<(), String> {
    if key.is_empty() || key.len() > 512 || key.chars().any(char::is_control) {
        Err("a record key is nonempty text without control characters".into())
    } else {
        Ok(())
    }
}

async fn mutation(
    store: &FoldDB,
    schema: &str,
    key: &KeyValue,
    record_json: &str,
) -> Result<Mutation, String> {
    let existing = read_live(store, schema, key).await?;
    let (kind, expected) = match &existing {
        Some(live) => (
            MutationType::Replace,
            CasExpectation::Revision {
                revision: live.revision.clone(),
            },
        ),
        None => (MutationType::Create, CasExpectation::Absent),
    };
    if record_json.len() > MAX_RECORD_JSON_BYTES {
        return Err(format!(
            "the record JSON is {} bytes; at most {MAX_RECORD_JSON_BYTES} bytes are allowed",
            record_json.len()
        ));
    }
    let value: Value =
        serde_json::from_str(record_json).map_err(|_| "the record is a JSON object".to_owned())?;
    let Value::Object(map) = value else {
        return Err("the record is a JSON object".into());
    };
    Ok(Mutation::with_uuid(
        uuid::Uuid::new_v4().to_string(),
        RecordTarget {
            schema: schema.to_owned(),
            key: key.clone(),
        },
        map.into_iter().collect::<HashMap<_, _>>(),
        kind,
        expected,
    ))
}

async fn read_live(
    store: &FoldDB,
    schema: &str,
    key: &KeyValue,
) -> Result<Option<SocialRecord>, String> {
    let filter = match &key.range {
        Some(range) => HashRangeFilter::HashRangeKey {
            hash: key.hash.clone().unwrap_or_default(),
            range: range.clone(),
        },
        None => HashRangeFilter::HashKey(key.hash.clone().unwrap_or_default()),
    };
    let found = store
        .query_executor()
        .point_records(schema, vec![filter])
        .await
        .map_err(|error| error.to_string())?;
    let Some(Some((_, record))) = found.into_iter().next() else {
        return Err(format!("the key could not be read in {schema}"));
    };
    let Some(record) = record.filter(|record| !record.deleted) else {
        return Ok(None);
    };
    Ok(Some(SocialRecord {
        hash: key.hash.clone().unwrap_or_default(),
        range: key.range.clone(),
        revision: stamp_revision(&record.stamp),
        record_json: serde_json::to_string(&record.fields)
            .map_err(|error| format!("the record could not be read: {error}"))?,
    }))
}

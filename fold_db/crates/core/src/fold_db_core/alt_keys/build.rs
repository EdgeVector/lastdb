//! Build, clear, and the reconcile on start.
//!
//! A key builds in two parts. First its old rows are deleted in batches.
//! Then the follower keeps it current while the build walks the schema's
//! records with the raw key scan, writes their entries in batches, and marks
//! the key ready at the end of the walk. A removed key's rows are deleted in
//! the same batches, then its definition.

use super::follower::Plan;
use super::rows::{self, KeyDef, KeyState};
use super::{AltKeys, Defs};
use crate::db_operations::DbOperations;
use crate::schema::types::field::FilterUtils;
use crate::schema::types::SchemaError;
use crate::schema::SchemaCore;
use crate::storage::disk_pack::local_alt_keys::SidecarHome;
use lastdb_model::record_space::{record_space_uuid, RECORD_PREFIX};
use lastdb_model::record_value::StoredRecord;
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// Most sidecar rows one clear batch deletes.
const CLEAR_ROWS: usize = 2000;
/// Most records one build batch reads.
const BUILD_ROWS: usize = 64;

/// One key with build or clear work.
struct Work {
    schema: String,
    name: String,
    def: KeyDef,
}

/// Remove the keys of every schema that no longer exists.
pub(super) async fn reconcile(alt: &AltKeys, schemas: &SchemaCore) -> Result<(), SchemaError> {
    let _held = alt.lock.lock().await;
    let Some(home) = alt.home.as_ref() else {
        return Ok(());
    };
    if alt.stopped.load(Ordering::Acquire) {
        return Ok(());
    }
    let mut defs = alt.defs().clone();
    let mut plan = Plan::default();
    let names: Vec<String> = defs.keys().cloned().collect();
    for schema in names {
        if schemas.resolve_schema(&schema).await?.is_none() {
            remove_schema(&mut defs, &schema, &mut plan);
        }
    }
    plan.finish(alt, home, defs, None).await
}

fn remove_schema(defs: &mut Defs, schema: &str, plan: &mut Plan) {
    for (name, def) in defs.get_mut(schema).into_iter().flatten() {
        if def.state != KeyState::Removing {
            def.state = KeyState::Removing;
            plan.touch(schema, name);
        }
    }
}

/// Do one batch of build or clear work. True when a batch ran. The caller
/// holds `alt.lock`.
pub(super) async fn maintain(
    alt: &AltKeys,
    db: &DbOperations,
    schemas: &SchemaCore,
    home: &Arc<SidecarHome>,
) -> Result<bool, SchemaError> {
    let defs = alt.defs().clone();
    let work = defs
        .iter()
        .flat_map(|(schema, keys)| keys.iter().map(move |(name, def)| (schema, name, def)))
        .find(|(_, _, def)| def.state != KeyState::Ready)
        .map(|(schema, name, def)| Work {
            schema: schema.clone(),
            name: name.clone(),
            def: def.clone(),
        });
    let Some(work) = work else {
        return Ok(false);
    };
    match &work.def.state {
        KeyState::Building { cleared: true, .. } => {
            build(alt, db, schemas, home, defs, &work).await?;
        }
        KeyState::Building { .. } | KeyState::Removing => clear(alt, home, defs, &work).await?,
        KeyState::Ready => return Ok(false),
    }
    Ok(true)
}

/// Delete one batch of the key's rows. After the last batch a removed key's
/// definition goes, and a building key starts its walk.
async fn clear(
    alt: &AltKeys,
    home: &Arc<SidecarHome>,
    mut defs: Defs,
    work: &Work,
) -> Result<(), SchemaError> {
    let mut plan = Plan::default();
    let mut found = 0;
    for prefix in [
        rows::ak_prefix(&work.schema, &work.name),
        rows::pk_prefix(&work.schema, &work.name),
    ] {
        let start = prefix.as_bytes().to_vec();
        let page = home
            .range(start, rows::prefix_end(&prefix), CLEAR_ROWS - found)
            .await?;
        found += page.len();
        for (row, _) in page {
            plan.delete(row);
        }
        if found == CLEAR_ROWS {
            break;
        }
    }
    if found < CLEAR_ROWS {
        if let Some(keys) = defs.get_mut(&work.schema) {
            if work.def.state == KeyState::Removing {
                keys.remove(&work.name);
            } else if let Some(def) = keys.get_mut(&work.name) {
                def.state = KeyState::Building {
                    cleared: true,
                    after: None,
                };
                (def.entries, def.missing) = (0, 0);
            }
            if keys.is_empty() {
                defs.remove(&work.schema);
            }
        }
        plan.touch(&work.schema, &work.name);
    }
    plan.finish(alt, home, defs, None).await
}

/// Write the entries of one batch of records, from the record after the
/// key's `after`. A short batch ends the walk and marks the key ready.
async fn build(
    alt: &AltKeys,
    db: &DbOperations,
    schemas: &SchemaCore,
    home: &Arc<SidecarHome>,
    mut defs: Defs,
    work: &Work,
) -> Result<(), SchemaError> {
    let mut plan = Plan::default();
    let Some(schema) = schemas.resolve_schema(&work.schema).await? else {
        remove_schema(&mut defs, &work.schema, &mut plan);
        return plan.finish(alt, home, defs, None).await;
    };
    let base = format!("{RECORD_PREFIX}{}:", record_space_uuid(&schema.name));
    let end = FilterUtils::create_prefix_end(&base)?;
    let start = match &work.def.state {
        KeyState::Building {
            after: Some(after), ..
        } => format!("{after}\0"),
        _ => base,
    };
    let (found, asked) = scan(db, &start, &end).await?;
    let full = found.len() == asked;
    let mut current = Vec::with_capacity(found.len());
    let mut last = None;
    for (row, value) in found {
        let record = StoredRecord::decode(&value)
            .map_err(|e| SchemaError::InvalidData(format!("a stored record: {e}")))?;
        current.push((record.key.clone(), Some(Arc::new(record))));
        last = Some(row);
    }
    plan.diff(home, &work.schema, &work.name, &work.def.recipe, &current)
        .await?;
    if let Some(def) = defs
        .get_mut(&work.schema)
        .and_then(|keys| keys.get_mut(&work.name))
    {
        def.state = match last.filter(|_| full) {
            Some(row) => KeyState::Building {
                cleared: true,
                after: Some(String::from_utf8(row).map_err(|_| {
                    SchemaError::InvalidData("a record row key is not UTF-8".into())
                })?),
            },
            None => KeyState::Ready,
        };
    }
    plan.touch(&work.schema, &work.name);
    plan.finish(alt, home, defs, None).await
}

/// Up to `BUILD_ROWS` record rows from `start`, and the count asked. A read
/// that is too large asks for fewer rows.
async fn scan(
    db: &DbOperations,
    start: &str,
    end: &str,
) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, usize), SchemaError> {
    let mut ask = BUILD_ROWS;
    loop {
        let read = db
            .read_scope()
            .await?
            .run_result(async {
                db.records()
                    .reader()
                    .scan_range_paged(start.as_bytes(), end.as_bytes(), ask)
                    .await
                    .map_err(SchemaError::from)
            })
            .await;
        match read {
            Ok(rows) => return Ok((rows, ask)),
            Err(SchemaError::ReadResourceLimit { .. }) if ask > 1 => ask /= 2,
            Err(error) => return Err(error),
        }
    }
}

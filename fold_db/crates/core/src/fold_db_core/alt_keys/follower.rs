//! The follower: one task per store keeps the sidecar current.
//!
//! Each step reads the change list after the sidecar's high-water mark, reads
//! the changed records by key in one batch, and writes one sidecar commit
//! that deletes the old entries, writes the new ones, and moves the mark. The
//! task then does one step of build or clear work. A record commit only wakes
//! the task. On a gap, a new change list, or damage to the sidecar itself (a
//! failed sidecar read or commit, or a row that does not decode), every key
//! builds again. Any other error, such as a busy node, keeps the high-water
//! mark and the key states, and the same step runs again after a backoff.
//!
//! One task does every sidecar write under `AltKeys.lock`, so each commit
//! comes from a read taken after the previous commit. A later commit for a
//! record therefore always reflects a later read of it.

use super::rows::{self, Hw, KeyDef, KeyState, Slot};
use super::{build, AltKeys, Defs, Retries};
use crate::db_operations::{Change, ChangePage, DbOperations, CHANGES_PAGE};
use crate::schema::types::{KeyValue, Schema, SchemaError};
use crate::schema::SchemaCore;
use crate::storage::disk_pack::local_alt_keys::SidecarHome;
use lastdb_model::record_value::StoredRecord;
use schema_types::alternate_key_recipe::{AlternateKeyRecipe, KeyOutcome};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;
use tracing::Instrument;

/// The longest the follower sleeps without a wake.
const IDLE: Duration = Duration::from_secs(30);
const FIRST_BACKOFF: Duration = Duration::from_secs(1);
const LAST_BACKOFF: Duration = Duration::from_secs(60);

/// The followed keys of each schema: name and recipe.
pub(super) type Followed = BTreeMap<String, Vec<(String, AlternateKeyRecipe)>>;
/// A record key and its current record, `None` when absent.
pub(super) type Current = Vec<(KeyValue, Option<Arc<StoredRecord>>)>;

/// Start the follower of one store. It stops when the store stops or drops.
pub(crate) fn spawn(alt: &Arc<AltKeys>, db: &Arc<DbOperations>, schemas: &Arc<SchemaCore>) {
    if alt.home.is_none() {
        return;
    }
    let wake = Arc::clone(&alt.wake);
    let (alt, db, schemas) = (
        Arc::downgrade(alt),
        Arc::downgrade(db),
        Arc::downgrade(schemas),
    );
    tokio::spawn(
        async move { run(&alt, &db, &schemas, &wake).await }
            .instrument(tracing::info_span!("alt_keys_follower")),
    );
}

async fn run(
    alt: &Weak<AltKeys>,
    db: &Weak<DbOperations>,
    schemas: &Weak<SchemaCore>,
    wake: &tokio::sync::Notify,
) {
    let (mut reconciled, mut backoff) = (false, FIRST_BACKOFF);
    let mut retries = Retries::default();
    loop {
        let (Some(a), Some(d), Some(s)) = (alt.upgrade(), db.upgrade(), schemas.upgrade()) else {
            return;
        };
        if a.stopped.load(Ordering::Acquire) {
            return;
        }
        let result = if reconciled {
            step(&a, &d, &s).await
        } else {
            build::reconcile(&a, &s).await.map(|()| {
                reconciled = true;
                true
            })
        };
        drop((d, s));
        let wait = match result {
            Ok(true) => {
                backoff = FIRST_BACKOFF;
                None
            }
            Ok(false) => {
                backoff = FIRST_BACKOFF;
                Some(IDLE)
            }
            Err(error) => {
                if a.home.as_ref().is_some_and(|home| home.take_damaged()) {
                    tracing::warn!(%error, "the alternate-key sidecar is damaged; every declared key builds again");
                    a.stale.store(true, Ordering::Release);
                } else {
                    retries.failed(&error);
                }
                let wait = backoff;
                backoff = (backoff * 2).min(LAST_BACKOFF);
                Some(wait)
            }
        };
        drop(a);
        match wait {
            Some(wait) => {
                tokio::select! {
                    () = wake.notified() => {}
                    () = tokio::time::sleep(wait) => {}
                }
            }
            None => tokio::task::yield_now().await,
        }
    }
}

/// One step. True when more work waits.
async fn step(alt: &AltKeys, db: &DbOperations, schemas: &SchemaCore) -> Result<bool, SchemaError> {
    let _held = alt.lock.lock().await;
    if alt.stopped.load(Ordering::Acquire) {
        return Ok(false);
    }
    let home = Arc::clone(alt.home()?);
    let defs = alt.defs().clone();
    if defs.is_empty() {
        return Ok(false);
    }
    let hw = alt.hw.borrow().clone();
    let followed = followed_keys(&defs);
    let names: Vec<String> = followed.keys().cloned().collect();
    let limit = if names.is_empty() { 0 } else { CHANGES_PAGE };
    let page = db.changes_after(hw.seq, limit, &names).await?;
    // A read through a key can find a damaged row too; it marks the home.
    let damaged = home.take_damaged();
    let stale = alt.stale.swap(false, Ordering::AcqRel);
    if stale || damaged || hw.id.is_empty() || page.gap || page.id != hw.id {
        restart(alt, &home, defs, &page).await?;
        return Ok(true);
    }
    let through = if names.is_empty() {
        page.head
    } else {
        page.through
    };
    if through != hw.seq || !page.changes.is_empty() {
        let mut plan = Plan::default();
        apply_changes(db, schemas, &home, &followed, &page.changes, &mut plan).await?;
        let hw = Hw {
            id: page.id.clone(),
            seq: through,
        };
        plan.finish(alt, &home, defs, Some(hw)).await?;
    }
    let built = build::maintain(alt, db, schemas, &home).await?;
    Ok(through < page.head || built)
}

/// The keys the follower keeps current, by schema.
fn followed_keys(defs: &Defs) -> Followed {
    defs.iter()
        .filter_map(|(schema, keys)| {
            let kept: Vec<_> = keys
                .iter()
                .filter(|(_, def)| def.followed())
                .map(|(name, def)| (name.clone(), def.recipe.clone()))
                .collect();
            (!kept.is_empty()).then(|| (schema.clone(), kept))
        })
        .collect()
}

/// Build every key again from the start of the change list `page` names.
async fn restart(
    alt: &AltKeys,
    home: &Arc<SidecarHome>,
    mut defs: Defs,
    page: &ChangePage,
) -> Result<(), SchemaError> {
    tracing::info!(
        id = %page.id,
        head = page.head,
        "the alternate-key sidecar does not follow this change list; every key builds again"
    );
    let mut plan = Plan::default();
    for (schema, keys) in &mut defs {
        for (name, def) in keys {
            if def.state != KeyState::Removing {
                *def = KeyDef::building(def.recipe.clone());
                plan.touch(schema, name);
            }
        }
    }
    let hw = Hw {
        id: page.id.clone(),
        seq: page.head,
    };
    plan.finish(alt, home, defs, Some(hw)).await
}

async fn apply_changes(
    db: &DbOperations,
    schemas: &SchemaCore,
    home: &Arc<SidecarHome>,
    followed: &Followed,
    changes: &[Change],
    plan: &mut Plan,
) -> Result<(), SchemaError> {
    let mut by_schema: BTreeMap<&str, Vec<KeyValue>> = BTreeMap::new();
    for change in changes {
        by_schema
            .entry(change.schema.as_str())
            .or_default()
            .push(KeyValue::new(change.hash.clone(), change.range.clone()));
    }
    for (name, keys) in by_schema {
        let Some(declared) = followed.get(name) else {
            continue;
        };
        let Some(schema) = schemas.resolve_schema(name).await? else {
            continue;
        };
        let current = read_current(db, &schema, keys).await?;
        for (key, recipe) in declared {
            plan.diff(home, name, key, recipe, &current).await?;
        }
    }
    Ok(())
}

/// The current records at `keys`, read by key in one batch. A key that does
/// not fit the schema is left out.
async fn read_current(
    db: &DbOperations,
    schema: &Schema,
    keys: Vec<KeyValue>,
) -> Result<Current, SchemaError> {
    let store = db.records();
    let cmp = store.key_comparison_context(schema)?;
    let (mut seen, mut kept, mut addrs) = (HashSet::new(), Vec::new(), Vec::new());
    for key in keys {
        let Ok(key) = cmp.canonical_key(key) else {
            continue;
        };
        let Ok(addr) = store.record_key(schema, &key) else {
            continue;
        };
        if seen.insert(key.clone()) {
            kept.push(key);
            addrs.push(addr);
        }
    }
    let found = store.read_records(&addrs).await?;
    Ok(kept.into_iter().zip(found).collect())
}

/// A record's value under one key, `None` for no entry and no count.
fn slot_of(recipe: &AlternateKeyRecipe, record: Option<&StoredRecord>) -> Option<Slot> {
    let record = record.filter(|r| r.is_live())?;
    match recipe.compute(&record.fields, record.key.range.as_deref()) {
        KeyOutcome::Entry { hash, range } => Some(Slot::Entry(KeyValue::new(Some(hash), range))),
        KeyOutcome::Omitted => None,
        KeyOutcome::Missing => Some(Slot::Missing),
    }
}

/// Count changes of one key: entries added and removed, missing added and removed.
#[derive(Default)]
struct Counts {
    entries_added: u64,
    entries_removed: u64,
    missing_added: u64,
    missing_removed: u64,
}

/// The rows of one sidecar commit.
#[derive(Default)]
pub(super) struct Plan {
    ops: Vec<(String, Option<Vec<u8>>)>,
    counts: BTreeMap<(String, String), Counts>,
    touched: BTreeSet<(String, String)>,
}

impl Plan {
    /// Write the definition row of this key in the commit, or delete it when
    /// the definitions no longer hold it.
    pub(super) fn touch(&mut self, schema: &str, name: &str) {
        self.touched.insert((schema.to_owned(), name.to_owned()));
    }

    pub(super) fn delete(&mut self, row: String) {
        self.ops.push((row, None));
    }

    /// Move the entries of each record under `name` to its current value.
    pub(super) async fn diff(
        &mut self,
        home: &Arc<SidecarHome>,
        schema: &str,
        name: &str,
        recipe: &AlternateKeyRecipe,
        current: &Current,
    ) -> Result<(), SchemaError> {
        let current: Vec<_> = current.iter().filter(|(k, _)| rows::indexable(k)).collect();
        let keys = current
            .iter()
            .map(|(k, _)| rows::pk_key(schema, name, k))
            .collect();
        let old = home.get_many(keys).await?;
        let mut by_pk: HashMap<String, Option<Slot>> = HashMap::new();
        for ((primary, record), old) in current.into_iter().zip(old) {
            let old = old
                .as_deref()
                .map(rows::decode::<Slot>)
                .transpose()
                .inspect_err(|_| home.mark_damaged())?;
            let new = slot_of(recipe, record.as_deref());
            if old == new {
                continue;
            }
            let counts = self
                .counts
                .entry((schema.to_owned(), name.to_owned()))
                .or_default();
            match &old {
                Some(Slot::Entry(matched)) => {
                    let row = rows::ak_key(schema, name, matched, primary);
                    self.ops.push((row, None));
                    counts.entries_removed += 1;
                }
                Some(Slot::Missing) => counts.missing_removed += 1,
                None => {}
            }
            match &new {
                Some(Slot::Entry(matched)) => {
                    let row = rows::ak_key(schema, name, matched, primary);
                    self.ops
                        .push((row, Some(rows::entry_row(primary, matched)?)));
                    counts.entries_added += 1;
                }
                Some(Slot::Missing) => counts.missing_added += 1,
                None => {}
            }
            by_pk.insert(rows::pk_key(schema, name, primary), new);
        }
        for (row, slot) in by_pk {
            let body = slot.as_ref().map(rows::encode::<Slot>).transpose()?;
            self.ops.push((row, body));
        }
        Ok(())
    }

    /// Apply the counts to `defs`, write the rows, the touched definitions,
    /// and `hw` in one commit, then publish the new state.
    pub(super) async fn finish(
        mut self,
        alt: &AltKeys,
        home: &Arc<SidecarHome>,
        mut defs: Defs,
        hw: Option<Hw>,
    ) -> Result<(), SchemaError> {
        for ((schema, name), c) in &self.counts {
            let Some(def) = defs.get_mut(schema).and_then(|keys| keys.get_mut(name)) else {
                continue;
            };
            def.entries = def
                .entries
                .saturating_add(c.entries_added)
                .saturating_sub(c.entries_removed);
            def.missing = def
                .missing
                .saturating_add(c.missing_added)
                .saturating_sub(c.missing_removed);
            self.touched.insert((schema.clone(), name.clone()));
        }
        for (schema, name) in &self.touched {
            let row = defs
                .get(schema)
                .and_then(|keys| keys.get(name))
                .map(rows::encode::<KeyDef>)
                .transpose()?;
            self.ops.push((rows::def_key(schema, name), row));
        }
        if let Some(hw) = &hw {
            self.ops
                .push((rows::HW_KEY.to_owned(), Some(rows::encode(hw)?)));
        }
        home.commit(self.ops).await?;
        alt.set_defs(defs);
        if let Some(hw) = hw {
            alt.hw.send_replace(hw);
        }
        Ok(())
    }
}

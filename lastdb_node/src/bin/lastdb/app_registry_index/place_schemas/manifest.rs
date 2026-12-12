//! Manifest schema entries, after the field-object expansion and the
//! normalization declare already applies.

use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::path::Path;

use fold_db::schema::types::DeclarativeSchemaDefinition;
use lastdb_api::{DatabasesRetention, DatabasesSchema};
use lastdb_node::exec::normalize_app_manifest_schema;

use super::definition_id;

#[derive(Clone)]
pub(super) struct Prepared {
    pub(super) schema: DeclarativeSchemaDefinition,
    /// The manifest schema form carries no retention, so this is `None` for every
    /// manifest entry.
    pub(super) retention: Option<DatabasesRetention>,
}

enum Slot {
    Ready(Box<Prepared>),
    Bad(String),
}

pub(super) struct Catalog {
    entries: BTreeMap<String, Slot>,
}

impl Catalog {
    pub(super) fn definition(&self, name: &str, signed_id: &str) -> Result<Prepared, String> {
        match self.entries.get(name) {
            None => Err(format!("no entry named '{name}'")),
            Some(Slot::Bad(error)) => Err(error.clone()),
            Some(Slot::Ready(item)) => {
                let id = definition_id::portable_id(&item.schema)
                    .map_err(|error| format!("definition id could not be computed: {error}"))?;
                if id == signed_id {
                    Ok(item.as_ref().clone())
                } else {
                    Err(format!(
                        "definition id {id}, which does not match the signed id"
                    ))
                }
            }
        }
    }

    /// Manifest schemas no access side names.
    ///
    /// A bad entry fails only when this installer is about to place it. A
    /// schema a side names keeps the signed-id path and is skipped here.
    pub(super) fn unnamed(
        &self,
        named: &BTreeMap<String, String>,
    ) -> Result<Vec<Prepared>, String> {
        let mut out = Vec::new();
        for (name, slot) in &self.entries {
            if named.contains_key(name) {
                continue;
            }
            match slot {
                Slot::Ready(item) => out.push(item.as_ref().clone()),
                Slot::Bad(error) => {
                    return Err(format!(
                        "schema '{name}' was not placed from the manifest: {error}"
                    ));
                }
            }
        }
        Ok(out)
    }
}

pub(super) fn load(source: &Path, app_id: &str) -> Result<Catalog, String> {
    let manifest = super::super::managed_manifest::load_manifest(source)?;
    let mut entries = BTreeMap::new();
    for entry in &manifest.schemas {
        match prepare_one(app_id, entry) {
            Ok(prepared) => put(
                &mut entries,
                prepared.schema.name.clone(),
                Slot::Ready(Box::new(prepared)),
            ),
            Err((label, error)) => put(
                &mut entries,
                declared_name(app_id, &label),
                Slot::Bad(error),
            ),
        }
    }
    Ok(Catalog { entries })
}

fn put(entries: &mut BTreeMap<String, Slot>, name: String, slot: Slot) {
    match entries.entry(name) {
        Entry::Occupied(mut entry) => {
            let label = entry.key().clone();
            entry.insert(Slot::Bad(format!("lists '{label}' more than once")));
        }
        Entry::Vacant(entry) => {
            entry.insert(slot);
        }
    }
}

fn declared_name(app_id: &str, raw_name: &str) -> String {
    match raw_name.split_once('/') {
        Some((namespace, local)) if !namespace.is_empty() && !local.is_empty() => {
            raw_name.to_owned()
        }
        _ => format!("{app_id}/{raw_name}"),
    }
}

fn prepare_one(app_id: &str, entry: &DatabasesSchema) -> Result<Prepared, (String, String)> {
    let label = entry.name.clone();
    let schema = match schema_types::DeclarativeSchemaDefinition::from_declared(entry.clone()) {
        Ok(schema) => DeclarativeSchemaDefinition::from(schema),
        Err(error) => return Err((label, format!("not a schema declaration: {error}"))),
    };
    let schema = match normalize_app_manifest_schema(app_id, schema) {
        Ok(schema) => schema,
        Err(error) => return Err((label, format!("cannot be declared: {error}"))),
    };
    Ok(Prepared {
        schema,
        retention: None,
    })
}

pub(super) fn refused(name: &str, reason: &str) -> String {
    format!("schema '{name}' was refused: {reason}")
}

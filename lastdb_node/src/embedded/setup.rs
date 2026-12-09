//! The `last-social-v1` setup, vendored from the people app.
//!
//! The file is the setup: shared albums plus Post, Reaction, and Member.
//! Schema names and the owning app come from that file. This module does not
//! keep a second list, and it does not grant `*`.

use std::sync::{Arc, OnceLock};

use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::Schema;

const TEMPLATE: &str = include_str!("setups/last-social-v1.json");
pub(super) const SETUP: &str = "last-social-v1";

#[derive(Clone)]
pub(super) struct Piece {
    pub app_id: String,
    pub name: String,
    schema: serde_json::Value,
}

/// The schema the last-social app may use.
///
/// The caller is that app. Its consent is the schema names in the vendored
/// setup, never `"*"`. A reserved core namespace is refused before that list
/// is consulted, including `lastdb:core:pairing`. A namespace that owns none
/// of those schemas is refused as well.
pub(super) fn require(name: &str) -> Result<Piece, String> {
    let namespace = name
        .split_once('/')
        .map_or(name, |(namespace, _)| namespace);
    if crate::pairing::is_reserved_namespace(namespace) {
        return Err(
            "lastdb:core:pairing is reserved; last-social is not consented for that namespace"
                .into(),
        );
    }
    let consented = pieces()?;
    if !consented.iter().any(|piece| piece.app_id == namespace) {
        return Err(format!(
            "last-social is not consented for namespace {namespace}"
        ));
    }
    consented
        .iter()
        .find(|piece| piece.name == name)
        .cloned()
        .ok_or_else(|| format!("last-social is not consented to use {name}"))
}

pub(super) async fn declare(store: &FoldDB) -> Result<(), String> {
    for piece in pieces()? {
        declare_one(store, piece).await?;
    }
    Ok(())
}

async fn declare_one(store: &FoldDB, piece: &Piece) -> Result<(), String> {
    let schema = prepared(piece)?;
    let name = schema.name.clone();
    store
        .schema_manager()
        .load_schema_internal(schema)
        .await
        .map_err(|error| error.to_string())?;
    let stored = store
        .schema_manager()
        .resolve_schema(&name)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("{name} did not store"))?;
    if stored.name != piece.name || stored.owner_app_id.as_deref() != Some(piece.app_id.as_str()) {
        return Err(format!("{name} is not owned by its template app"));
    }
    Ok(())
}

fn prepared(piece: &Piece) -> Result<Schema, String> {
    let mut value = piece.schema.clone();
    schema_types::expand_manifest_schema(&mut value)
        .map_err(|error| format!("{}: {error}", piece.name))?;
    let wire: schema_types::DeclarativeSchemaDefinition =
        serde_json::from_value(value).map_err(|error| format!("{}: {error}", piece.name))?;
    let mut schema = Schema::from(wire);
    schema
        .normalize_owned_declaration("app_id", &piece.app_id)
        .map_err(|error| format!("{}: {error}", piece.name))?;
    Ok(schema)
}

fn pieces() -> Result<&'static [Piece], String> {
    static CACHE: OnceLock<Vec<Piece>> = OnceLock::new();
    if CACHE.get().is_none() {
        let parsed = parse_template()?;
        let _ = CACHE.set(parsed);
    }
    CACHE
        .get()
        .map(Vec::as_slice)
        .ok_or_else(|| "last-social-v1 template is unavailable".to_owned())
}

fn parse_template() -> Result<Vec<Piece>, String> {
    let raw: Vec<serde_json::Value> = serde_json::from_str(TEMPLATE)
        .map_err(|error| format!("last-social-v1 template: {error}"))?;
    let mut pieces = Vec::with_capacity(raw.len());
    for entry in raw {
        pieces.push(piece(entry)?);
    }
    if pieces.is_empty() {
        return Err("last-social-v1 template is empty".into());
    }
    Ok(pieces)
}

fn piece(entry: serde_json::Value) -> Result<Piece, String> {
    let app_id = entry
        .get("app_id")
        .and_then(serde_json::Value::as_str)
        .filter(|app| !app.is_empty() && !app.contains('/'))
        .ok_or("last-social-v1 template entry has no app_id")?
        .to_owned();
    let schema = entry
        .get("schema")
        .cloned()
        .ok_or("last-social-v1 template entry has no schema")?;
    let name = schema
        .get("name")
        .and_then(serde_json::Value::as_str)
        .ok_or("last-social-v1 template schema has no name")?
        .to_owned();
    let prefix = format!("{app_id}/");
    if !name.starts_with(&prefix) || name.len() == prefix.len() {
        return Err(format!("{name} is not in the {app_id} namespace"));
    }
    Ok(Piece {
        app_id,
        name,
        schema,
    })
}

pub(super) fn open_store(host: &crate::host::Host, database: &str) -> Result<Arc<FoldDB>, String> {
    let id = host
        .owned
        .id_of(database)
        .ok_or_else(|| format!("no database {database}"))?;
    let open = host
        .databases
        .get(&id)
        .ok_or_else(|| format!("database {id} is not open"))?;
    Ok(Arc::clone(&open.store))
}

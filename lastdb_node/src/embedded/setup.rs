//! Apply a setup document the caller supplies, and enforce it later.
//!
//! The document is a JSON array of `{ "app_id", "schema" }`. This module does
//! not name an app or a schema of its own, and it does not grant `"*"`.
//! `lastdb:core:pairing` and every `lastdb:core:` namespace are reserved.
//! A record call accepts a schema only when that document declared it into
//! this database.

use std::collections::BTreeSet;
use std::sync::Arc;

use fold_db::fold_db_core::FoldDB;
use fold_db::schema::types::Schema;

const MAX_SETUP_BYTES: usize = 1_048_576;

pub(super) struct Piece {
    app_id: String,
    name: String,
    schema: Schema,
}

fn is_reserved(namespace: &str) -> bool {
    let normalized = namespace.trim().to_ascii_lowercase();
    crate::pairing::is_reserved_namespace(&normalized)
}

/// Refuse a reserved namespace, then accept `name` only when this database
/// holds that owned declaration.
///
/// # Errors
///
/// The namespace is reserved, or this database was not given `name` by the
/// setup that declared it.
pub(super) async fn require(store: &FoldDB, name: &str) -> Result<(), String> {
    let namespace = namespace_of(name);
    if is_reserved(namespace) {
        return Err(
            "lastdb:core:pairing is reserved; the app is not consented for that namespace".into(),
        );
    }
    let stored = store
        .schema_manager()
        .resolve_schema(name)
        .await
        .map_err(|error| error.to_string())?;
    match stored {
        Some(schema) if schema.owner_app_id.as_deref() == Some(namespace) => Ok(()),
        Some(_) => Err(format!(
            "the app is not consented for namespace {namespace}"
        )),
        None => Err(format!("the app is not consented to use {name}")),
    }
}

pub(super) fn parse(bytes: &[u8]) -> Result<Vec<Piece>, String> {
    if bytes.len() > MAX_SETUP_BYTES {
        return Err(format!(
            "the setup document is {} bytes; at most {MAX_SETUP_BYTES} bytes are allowed",
            bytes.len()
        ));
    }
    let raw: Vec<serde_json::Value> = serde_json::from_slice(bytes)
        .map_err(|_| "the setup document is a JSON array".to_owned())?;
    if raw.is_empty() {
        return Err("the setup declares no schemas".into());
    }
    let mut pieces = Vec::with_capacity(raw.len());
    let mut names = BTreeSet::new();
    for entry in raw {
        let piece = piece(&entry)?;
        if !names.insert(piece.name.clone()) {
            return Err(format!("{} is declared more than once", piece.name));
        }
        pieces.push(piece);
    }
    Ok(pieces)
}

pub(super) async fn declare(store: &FoldDB, pieces: Vec<Piece>) -> Result<(), String> {
    for piece in pieces {
        declare_one(store, piece).await?;
    }
    Ok(())
}

async fn declare_one(store: &FoldDB, piece: Piece) -> Result<(), String> {
    let name = piece.schema.name.clone();
    store
        .schema_manager()
        .load_schema_internal(piece.schema)
        .await
        .map_err(|error| error.to_string())?;
    let stored = store
        .schema_manager()
        .resolve_schema(&name)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("{name} did not store"))?;
    if stored.name != piece.name || stored.owner_app_id.as_deref() != Some(piece.app_id.as_str()) {
        return Err(format!("{name} is not owned by its declaring app"));
    }
    Ok(())
}

fn prepared(mut value: serde_json::Value, app_id: &str, name: &str) -> Result<Schema, String> {
    schema_types::expand_manifest_schema(&mut value).map_err(|error| format!("{name}: {error}"))?;
    let wire: schema_types::DeclarativeSchemaDefinition =
        serde_json::from_value(value).map_err(|error| format!("{name}: {error}"))?;
    let mut schema = Schema::from(wire);
    schema
        .normalize_owned_declaration("app_id", app_id)
        .map_err(|error| format!("{name}: {error}"))?;
    Ok(schema)
}

fn piece(entry: &serde_json::Value) -> Result<Piece, String> {
    let app_id = entry
        .get("app_id")
        .and_then(serde_json::Value::as_str)
        .filter(|app| {
            !app.is_empty()
                && *app == app.trim()
                && !app.chars().any(char::is_control)
                && !app.contains('/')
                && *app != "*"
        })
        .ok_or("a setup entry needs an app_id")?
        .to_owned();
    if is_reserved(&app_id) {
        return Err(
            "lastdb:core:pairing is reserved; the app is not consented for that namespace".into(),
        );
    }
    let raw_schema = entry
        .get("schema")
        .cloned()
        .ok_or("a setup entry needs a schema")?;
    let name = raw_schema
        .get("name")
        .and_then(serde_json::Value::as_str)
        .filter(|name| *name != "*")
        .ok_or("a setup schema needs a name")?
        .to_owned();
    let prefix = format!("{app_id}/");
    if !name.starts_with(&prefix) || name.len() == prefix.len() {
        return Err(format!("{name} is not in the {app_id} namespace"));
    }
    let schema = prepared(raw_schema, &app_id, &name)?;
    Ok(Piece {
        app_id,
        name,
        schema,
    })
}

fn namespace_of(name: &str) -> &str {
    name.split_once('/')
        .map_or(name, |(namespace, _)| namespace)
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

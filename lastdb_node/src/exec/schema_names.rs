//! Resolve the schema name a request gives to the canonical name of one loaded schema: the
//! exact name, an identity hash, `<app>/<name>`, or a descriptive name, exact and then
//! case-folded. A name that matches more than one schema is refused.

use std::collections::HashSet;

use fold_db::schema::types::Schema;
use fold_db::schema::{SchemaState, SchemaWithState};

use super::reply::HostError;
use crate::host::Host;

pub(in crate::exec) fn resolve_schema_name(
    host: &Host,
    name: &str,
) -> Result<Option<String>, HostError> {
    let mgr = host.records()?.schema_manager();
    let has = |n: &str| {
        mgr.get_schema_metadata(n)
            .map(|s| s.is_some())
            .map_err(|e| HostError::internal(e.to_string()))
    };
    if has(name)? {
        return Ok(Some(name.to_string()));
    }
    let schemas = mgr
        .get_schemas_with_states()
        .map_err(|e| HostError::internal(e.to_string()))?;
    if let Some(c) = resolve_exact_alias(name, &schemas)? {
        return Ok(Some(c));
    }
    let trimmed = name.trim();
    if trimmed != name && !trimmed.is_empty() && has(trimmed)? {
        return Ok(Some(trimmed.to_string()));
    }
    resolve_folded(trimmed, &schemas)
}

fn resolve_folded(t: &str, schemas: &[SchemaWithState]) -> Result<Option<String>, HostError> {
    if t.is_empty() {
        return Ok(None);
    }
    let f = t.to_lowercase();
    resolve_matches(
        t,
        schemas.iter().filter(|e| {
            e.schema
                .descriptive_name
                .as_deref()
                .is_some_and(|v| v.to_lowercase() == f)
        }),
    )
}

fn resolve_exact_alias(
    req: &str,
    schemas: &[SchemaWithState],
) -> Result<Option<String>, HostError> {
    let split = req
        .split_once('/')
        .filter(|(o, l)| !o.is_empty() && !l.is_empty());
    for kind in [0u8, 1, 2] {
        if kind == 1 && split.is_none() {
            continue;
        }
        let iter = schemas.iter().filter(|e| match kind {
            0 => e.schema.identity_hash.as_deref() == Some(req),
            1 => split.is_some_and(|(o, l)| {
                e.schema.owner_app_id.as_deref() == Some(o)
                    && (e.schema.name == l || e.schema.descriptive_name.as_deref() == Some(l))
            }),
            _ => e.schema.descriptive_name.as_deref() == Some(req),
        });
        if let Some(c) = resolve_matches(req, iter)? {
            return Ok(Some(c));
        }
    }
    Ok(None)
}

fn resolve_matches<'a>(
    req: &str,
    matches: impl Iterator<Item = &'a SchemaWithState>,
) -> Result<Option<String>, HostError> {
    let (mut blocked, mut seen, mut cands) = (false, HashSet::new(), Vec::<&Schema>::new());
    for entry in matches {
        if entry.state == SchemaState::Blocked {
            blocked = true;
        } else if seen.insert(entry.schema.name.as_str()) {
            cands.push(&entry.schema);
        }
    }
    let names: HashSet<&str> = cands.iter().map(|s| s.name.as_str()).collect();
    cands.retain(|s| {
        s.name
            .split_once(':')
            .is_none_or(|(_, b)| !names.contains(b))
    });
    match cands.len() {
        0 if blocked => Err(HostError::from(fold_db::schema::SchemaError::Blocked(
            format!("Schema '{req}' is blocked and cannot be queried or mutated"),
        ))),
        0 => Ok(None),
        1 => Ok(Some(cands[0].name.clone())),
        _ => {
            cands.sort_by(|a, b| a.name.cmp(&b.name));
            let details = cands
                .iter()
                .map(|s| {
                    format!(
                        "canonical={} descriptive_name={} owner_app_id={}",
                        s.name,
                        s.descriptive_name.as_deref().unwrap_or("<none>"),
                        s.owner_app_id.as_deref().unwrap_or("<none>"),
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            Err(HostError::new(
                lastdb_api::ErrorCode::Conflict,
                format!("descriptive_name '{req}' is ambiguous; pin the schema by canonical name. Candidates: {details}. Example: lastdb get <canonical-name> --key-hash <hash>"),
            ))
        }
    }
}

//! Two-level schema declaration reconciliation: Declaration (by hash) → Schema superset (by name).
//!
//! Each app submits a **Declaration** naming the exact fields and sparse `field_keys` it reads or
//! writes. The database stores one live **Schema** per name — the monotonic superset of every
//! compatible Declaration placed under that name:
//!
//! - Immutable core (HTTP 409 on mismatch): `owner_app_id`, `descriptive_name`, `schema_type`,
//!   `file_required`, primary key shape (`record_keys.primary`), types of overlapping fields
//!   (except `Any` narrowing to a concrete type), and conflicting non-empty `field_descriptions`.
//! - Additive field union: fields from the installed Schema and incoming Declaration are unioned;
//!   existing field metadata is preserved, and omitted optional descriptions never fail or wipe.
//! - Sparse `field_keys`:
//!   - Cross-namespace callers on `apps.sock` (`caller != namespace`) always preserve installed
//!     `field_keys`, may add new `field_keys` on unmarked fields (up to `MAX_KEYS`), and are
//!     refused with HTTP 403 when attempting to modify or clear an already-installed `field_key`.
//!   - Same-namespace callers (`caller == namespace`) and the owner socket retain full control
//!     over `field_keys` on fields present in their Declaration, while preserving extra fields
//!     and marks added by other declarations that are absent from the incoming Declaration.

use fold_db::schema::schema_superset::{
    active_key, copy_field_metadata, field_set, incompatible_declaration_diffs, non_empty,
    strip_inactive_field_keys, BREAKING_CHANGE,
};
use fold_db::schema::types::{FieldValueType, Schema};
use fold_db::schema::SchemaState;
use schema_types::IdentityRecompute;

use crate::exec::reply::HostError;
use crate::host::Host;

const BLOCKED_SCHEMA: &str = "schema removal is in progress";

/// Caller authorization scope for `field_keys` and field metadata reconciliation.
pub(super) enum CallerScope<'a> {
    /// Owner socket (`owner.sock` without cross-namespace `X-LastDB-App`) or same-namespace app.
    OwnerOrNamespace,
    /// Cross-namespace app (`caller != namespace`).
    CrossNamespace { caller: &'a str, namespace: &'a str },
}

/// Result of reconciling an incoming Declaration against the local catalog.
pub(super) enum MergeOutcome {
    /// No schema installed yet; caller should store the prepared declaration.
    New(Box<Schema>),
    /// Installed Schema superset already satisfies the declaration; no store write needed.
    Reuse(Box<Schema>),
    /// Merged superset differs from installed Schema; caller should store the updated Schema.
    Update(Box<Schema>),
}

impl MergeOutcome {
    pub(super) fn schema(&self) -> &Schema {
        match self {
            Self::New(schema) | Self::Reuse(schema) | Self::Update(schema) => schema,
        }
    }
}

pub(super) fn reconcile(
    host: &Host,
    local_id: &str,
    incoming: &Schema,
    scope: &CallerScope<'_>,
) -> Result<MergeOutcome, HostError> {
    incoming
        .validate_owned_schema()
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::Conflict, e))?;
    let Some(installed) = find_installed(host, local_id, incoming)? else {
        let mut fresh = incoming.clone();
        strip_inactive_field_keys(&mut fresh);
        fresh.field_hashes.clear();
        fresh.ensure_field_hashes();
        return Ok(MergeOutcome::New(Box::new(fresh)));
    };
    let diffs = incompatible_declaration_diffs(&installed, incoming);
    if !diffs.is_empty() {
        return Err(HostError::new(
            lastdb_api::ErrorCode::Conflict,
            format!("{BREAKING_CHANGE}: {}", diffs.join("; ")),
        ));
    }
    let mut merged = installed.clone();
    merge_fields(&mut merged, &installed, incoming, scope)?;
    merge_field_keys(&mut merged, &installed, incoming, scope)?;
    merged
        .apply_field_keys()
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::Conflict, e))?;
    if let IdentityRecompute::RefusedDowngrade { stored, binary } =
        merged.recompute_identity_hash_unless_newer()
    {
        tracing::warn!(
            schema = %merged.name,
            stored_algo_version = stored,
            binary_algo_version = binary,
            "refusing to downgrade schema identity minted by a newer algorithm",
        );
    }
    merged.ensure_field_hashes();
    if merged == installed {
        return Ok(MergeOutcome::Reuse(Box::new(installed)));
    }
    Ok(MergeOutcome::Update(Box::new(merged)))
}

fn find_installed(
    host: &Host,
    local_id: &str,
    incoming: &Schema,
) -> Result<Option<Schema>, HostError> {
    let mgr = host.records()?.schema_manager();
    if mgr
        .is_schema_blocked(local_id)
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::Conflict, e.to_string()))?
    {
        return Err(HostError::from(fold_db::schema::SchemaError::Blocked(
            BLOCKED_SCHEMA.to_owned(),
        )));
    }
    let entries = mgr
        .get_schemas_with_states()
        .map_err(|e| HostError::new(lastdb_api::ErrorCode::Conflict, e.to_string()))?;
    let mut found: Option<Schema> = None;
    for entry in entries {
        let schema = &entry.schema;
        let matches_identity =
            incoming.identity_hash.is_some() && schema.identity_hash == incoming.identity_hash;
        let matches_alias = schema.owner_app_id == incoming.owner_app_id
            && schema.descriptive_name == incoming.descriptive_name;
        if !(schema.name == local_id || matches_identity || matches_alias) {
            continue;
        }
        if entry.state == SchemaState::Blocked {
            return Err(HostError::from(fold_db::schema::SchemaError::Blocked(
                BLOCKED_SCHEMA.to_owned(),
            )));
        }
        if let Some(prev) = &found {
            return Err(HostError::new(
                lastdb_api::ErrorCode::Conflict,
                format!(
                    "{BREAKING_CHANGE}: declaration for '{local_id}' matches multiple installed schemas ('{}' and '{}')",
                    prev.name, schema.name
                ),
            ));
        }
        found = Some(entry.schema);
    }
    Ok(found)
}

fn merge_fields(
    merged: &mut Schema,
    installed: &Schema,
    incoming: &Schema,
    scope: &CallerScope<'_>,
) -> Result<(), HostError> {
    let sf = field_set(installed);
    let pf = field_set(incoming);
    if !pf.is_subset(&sf) || (merged.fields.is_none() && incoming.fields.is_some()) {
        merged.fields = Some(sf.union(&pf).copied().map(str::to_owned).collect());
    }
    if matches!(scope, CallerScope::OwnerOrNamespace) {
        let missing_purpose = non_empty(merged.purpose_statement.as_ref()).is_none();
        if let Some(purpose) =
            non_empty(incoming.purpose_statement.as_ref()).filter(|_| missing_purpose)
        {
            merged.purpose_statement = Some(purpose.to_owned());
        }
    }
    for &field in &pf {
        if sf.contains(field) {
            merge_overlapping_field(merged, installed, incoming, field, scope)?;
        } else {
            insert_new_field(merged, incoming, field);
        }
    }
    Ok(())
}

fn merge_overlapping_field(
    merged: &mut Schema,
    installed: &Schema,
    incoming: &Schema,
    field: &str,
    scope: &CallerScope<'_>,
) -> Result<(), HostError> {
    let st = installed.get_field_type(field);
    let pt = incoming.get_field_type(field);
    let retyped = *st == FieldValueType::Any && *pt != FieldValueType::Any;
    if st != pt {
        if !retyped {
            return Err(HostError::new(
                lastdb_api::ErrorCode::Conflict,
                format!("{BREAKING_CHANGE}: field '{field}' changed type from {st} to {pt}"),
            ));
        }
        if let CallerScope::CrossNamespace { caller, namespace } = scope {
            return Err(HostError::new(
                lastdb_api::ErrorCode::PermissionDenied,
                format!("app '{caller}' may not narrow field '{field}' on namespace '{namespace}'"),
            ));
        }
    }
    let sd = non_empty(installed.field_descriptions.get(field));
    let pd = non_empty(incoming.field_descriptions.get(field));
    if let (Some(old_desc), Some(new_desc)) = (sd, pd) {
        if old_desc != new_desc {
            return Err(HostError::new(
                lastdb_api::ErrorCode::Conflict,
                format!(
                    "{BREAKING_CHANGE}: field '{field}' description changed from {old_desc:?} to {new_desc:?} (field descriptions are part of the immutable schema identity)"
                ),
            ));
        }
    }
    let mut hash_stale = false;
    if retyped {
        merged.field_types.insert(field.to_owned(), pt.clone());
        hash_stale = true;
    }
    if matches!(scope, CallerScope::OwnerOrNamespace) {
        if let Some(desc) = pd.filter(|_| sd.is_none()) {
            merged
                .field_descriptions
                .insert(field.to_owned(), desc.to_owned());
            hash_stale = true;
        }
        copy_field_metadata(merged, incoming, field);
    }
    if hash_stale {
        merged.field_hashes.remove(field);
    }
    Ok(())
}

fn insert_new_field(merged: &mut Schema, incoming: &Schema, field: &str) {
    if let Some(kind) = incoming.field_types.get(field) {
        merged.field_types.insert(field.to_owned(), kind.clone());
    }
    if let Some(desc) = non_empty(incoming.field_descriptions.get(field)) {
        merged
            .field_descriptions
            .insert(field.to_owned(), desc.to_owned());
    }
    copy_field_metadata(merged, incoming, field);
    merged.field_hashes.remove(field);
}

fn merge_field_keys(
    merged: &mut Schema,
    installed: &Schema,
    incoming: &Schema,
    scope: &CallerScope<'_>,
) -> Result<(), HostError> {
    match scope {
        CallerScope::CrossNamespace { caller, namespace } => {
            for (field, mark) in &incoming.field_keys {
                if mark.alternate_key.is_none() && mark.sorted.is_none() {
                    continue;
                }
                let existing = active_key(installed, field);
                let next = active_key(incoming, field);
                if existing.is_some() {
                    if next != existing {
                        return Err(HostError::new(
                            lastdb_api::ErrorCode::PermissionDenied,
                            format!(
                                "app '{caller}' may not modify existing field_key '{field}' on namespace '{namespace}'"
                            ),
                        ));
                    }
                } else if next.is_some() {
                    merged.field_keys.insert(field.clone(), mark.clone());
                }
            }
        }
        CallerScope::OwnerOrNamespace => {
            for field in field_set(incoming)
                .into_iter()
                .chain(incoming.field_keys.keys().map(String::as_str))
            {
                let has_key = active_key(incoming, field).is_some();
                if let Some(mark) = incoming.field_keys.get(field).filter(|_| has_key) {
                    merged.field_keys.insert(field.to_owned(), mark.clone());
                } else {
                    merged.field_keys.remove(field);
                }
            }
        }
    }
    Ok(())
}

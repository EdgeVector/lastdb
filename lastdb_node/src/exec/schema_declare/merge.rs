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

use std::collections::{BTreeSet, HashMap};

use fold_db::schema::types::{FieldValueType, Schema};
use schema_types::record_keys::RecordKeyDefinition;
use schema_types::IdentityRecompute;

use crate::exec::reply::HostError;
use crate::host::Host;

const BREAKING_CHANGE: &str = "this declaration changes an existing field or the immutable core of an installed schema; declare a new schema name and copy the records explicitly";

/// Caller authorization scope for `field_keys` reconciliation.
pub(super) enum CallerScope<'a> {
    /// Owner socket (`folddb.sock`) or same-namespace app (`caller == namespace`).
    OwnerOrNamespace,
    /// Cross-namespace app on `apps.sock` (`caller != namespace`).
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
        .map_err(|e| HostError::new(409, e))?;
    let Some(installed) = find_installed(host, local_id, incoming)? else {
        let mut fresh = incoming.clone();
        fresh.field_hashes.clear();
        fresh.ensure_field_hashes();
        return Ok(MergeOutcome::New(Box::new(fresh)));
    };
    check_immutable_core(&installed, incoming)?;
    let mut merged = installed.clone();
    merge_fields(&mut merged, &installed, incoming)?;
    merge_field_keys(&mut merged, &installed, incoming, scope)?;
    merged
        .apply_field_keys()
        .map_err(|e| HostError::new(409, e))?;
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
    let schemas = host
        .records()?
        .schema_manager()
        .get_schemas()
        .map_err(|e| HostError::new(409, e.to_string()))?;
    let mut found = None;
    for schema in schemas.values() {
        let matches_identity =
            incoming.identity_hash.is_some() && schema.identity_hash == incoming.identity_hash;
        let matches_alias = schema.owner_app_id == incoming.owner_app_id
            && schema.descriptive_name == incoming.descriptive_name;
        if !(schema.name == local_id || matches_identity || matches_alias) {
            continue;
        }
        if found.is_some() {
            return Err(HostError::new(409, BREAKING_CHANGE));
        }
        found = Some(schema.clone());
    }
    Ok(found)
}

fn check_immutable_core(installed: &Schema, incoming: &Schema) -> Result<(), HostError> {
    if installed.owner_app_id != incoming.owner_app_id
        || installed.descriptive_name != incoming.descriptive_name
        || installed.schema_type != incoming.schema_type
    {
        return Err(HostError::new(409, BREAKING_CHANGE));
    }
    if installed.file_required != incoming.file_required {
        return Err(HostError::new(
            409,
            "changing the file requirement needs a new schema identity",
        ));
    }
    installed
        .check_record_keys_update(incoming)
        .map_err(|e| HostError::new(409, e))?;
    Ok(())
}

fn merge_fields(
    merged: &mut Schema,
    installed: &Schema,
    incoming: &Schema,
) -> Result<(), HostError> {
    let sf = field_set(installed);
    let pf = field_set(incoming);
    if !pf.is_subset(&sf) {
        merged.fields = Some(sf.union(&pf).copied().map(str::to_owned).collect());
    }
    let missing_purpose = non_empty(merged.purpose_statement.as_ref()).is_none();
    if let Some(purpose) =
        non_empty(incoming.purpose_statement.as_ref()).filter(|_| missing_purpose)
    {
        merged.purpose_statement = Some(purpose.to_owned());
    }
    for &field in &pf {
        if sf.contains(field) {
            merge_overlapping_field(merged, installed, incoming, field)?;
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
) -> Result<(), HostError> {
    let st = installed.field_types.get(field);
    let pt = incoming.field_types.get(field);
    let retyped = matches!(st, None | Some(FieldValueType::Any))
        && pt.is_some_and(|kind| *kind != FieldValueType::Any);
    if st != pt && !retyped {
        return Err(HostError::new(409, BREAKING_CHANGE));
    }
    let sd = non_empty(installed.field_descriptions.get(field));
    let pd = non_empty(incoming.field_descriptions.get(field));
    if sd.is_some() && pd.is_some() && sd != pd {
        return Err(HostError::new(409, BREAKING_CHANGE));
    }
    let mut hash_stale = false;
    if let Some(kind) = pt.filter(|_| retyped) {
        merged.field_types.insert(field.to_owned(), kind.clone());
        hash_stale = true;
    }
    if let Some(desc) = pd.filter(|_| sd.is_none()) {
        merged
            .field_descriptions
            .insert(field.to_owned(), desc.to_owned());
        hash_stale = true;
    }
    if hash_stale {
        merged.field_hashes.remove(field);
    }
    copy_field_metadata(merged, incoming, field);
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

fn copy_field_metadata(merged: &mut Schema, incoming: &Schema, field: &str) {
    copy_missing(&mut merged.field_versions, &incoming.field_versions, field);
    copy_missing(
        &mut merged.field_declarations,
        &incoming.field_declarations,
        field,
    );
    copy_missing(
        &mut merged.field_classifications,
        &incoming.field_classifications,
        field,
    );
    copy_missing(
        &mut merged.field_interest_categories,
        &incoming.field_interest_categories,
        field,
    );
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
                            403,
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
            for field in field_set(incoming) {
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

fn active_key<'a>(schema: &'a Schema, field: &str) -> Option<&'a RecordKeyDefinition> {
    schema
        .record_keys
        .as_ref()
        .and_then(|keys| keys.alternates.get(field))
}

fn field_set(schema: &Schema) -> BTreeSet<&str> {
    schema.fields.iter().flatten().map(String::as_str).collect()
}

fn non_empty(value: Option<&String>) -> Option<&str> {
    value.map(String::as_str).filter(|text| !text.is_empty())
}

fn copy_missing<V: Clone>(dst: &mut HashMap<String, V>, src: &HashMap<String, V>, field: &str) {
    if let Some(value) = src.get(field) {
        dst.entry(field.to_owned()).or_insert_with(|| value.clone());
    }
}

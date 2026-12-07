//! Structural and future-shape predicates for forward-compatible v2 catalog entries.

use crate::list::valid_sha;
use crate::{
    valid_source, Access, Dependencies, DependencyDeclaration as _, PublisherDelegation, SchemaSet,
};
use serde_json::{Map, Value};

pub(super) const KNOWN_DELEGATION_FIELDS: &[&str] = &["delegate_key", "app_id", "root_sig"];
pub(super) const KNOWN_ACCESS_FIELDS: &[&str] = &["read", "write", "extensions"];

enum FieldCheck {
    Valid,
    FutureShape,
    Invalid,
}

pub(super) fn core_known_fields_present_and_typed(obj: &Map<String, Value>) -> bool {
    const REQUIRED_STRINGS: &[&str] = &[
        "app_id",
        "channel",
        "app_version",
        "source",
        "sha",
        "lastdb_build",
        "publisher_account",
        "publisher_key",
        "publisher_sig",
        "status",
        "published_at",
    ];
    REQUIRED_STRINGS
        .iter()
        .all(|field| obj.get(*field).is_some_and(Value::is_string))
        && obj.get("api_version").is_some_and(Value::is_u64)
        && obj
            .get("source")
            .and_then(Value::as_str)
            .is_some_and(valid_source)
        && obj
            .get("sha")
            .and_then(Value::as_str)
            .is_some_and(valid_sha)
        && obj
            .get("publisher_account")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
}

fn is_nonempty_str(value: &Value) -> bool {
    value.as_str().is_some_and(|s| !s.trim().is_empty())
}

fn is_nonempty_object(value: &Value) -> bool {
    value.as_object().is_some_and(|m| !m.is_empty())
}

fn is_structured_map_or_list(value: &Value) -> bool {
    value.as_object().is_some_and(|m| {
        !m.is_empty()
            && m.values()
                .all(|e| is_nonempty_str(e) || is_nonempty_object(e))
    }) || value.as_array().is_some_and(|a| {
        !a.is_empty()
            && a.iter()
                .all(|e| is_nonempty_str(e) || is_nonempty_object(e))
    })
}

fn is_future_extensions(value: &Value) -> bool {
    value.as_object().is_some_and(|m| {
        !m.is_empty()
            && m.values()
                .all(|e| is_nonempty_str(e) || is_nonempty_object(e) || e.is_boolean())
    }) || value.as_array().is_some_and(|a| {
        !a.is_empty()
            && a.iter().any(is_nonempty_object)
            && a.iter()
                .all(|e| is_nonempty_str(e) || is_nonempty_object(e))
    })
}

fn is_valid_schema_set(value: &Value) -> bool {
    serde_json::from_value::<SchemaSet>(value.clone()).is_ok_and(|read| {
        crate::access_well_formed(&Access {
            read,
            write: SchemaSet::All(crate::ALL_SCHEMAS.into()),
            extensions: Vec::new(),
        })
    })
}

fn is_valid_extensions(value: &Value) -> bool {
    serde_json::from_value::<Vec<String>>(value.clone()).is_ok_and(|extensions| {
        crate::access_well_formed(&Access {
            read: SchemaSet::All(crate::ALL_SCHEMAS.into()),
            write: SchemaSet::All(crate::ALL_SCHEMAS.into()),
            extensions,
        })
    })
}

fn is_future_outbox_version(value: &Value) -> bool {
    is_nonempty_object(value)
        || is_nonempty_str(value)
        || value.as_array().is_some_and(|a| {
            !a.is_empty()
                && a.iter().all(|e| {
                    e.as_u64()
                        .is_some_and(|n| n > 0 && u32::try_from(n).is_ok())
                })
        })
}

fn check_value(
    value: &Value,
    matches_current: impl FnOnce(&Value) -> bool,
    matches_future: impl FnOnce(&Value) -> bool,
) -> FieldCheck {
    if matches_current(value) {
        FieldCheck::Valid
    } else if matches_future(value) {
        FieldCheck::FutureShape
    } else {
        FieldCheck::Invalid
    }
}

fn combine_field_checks(
    checks: impl IntoIterator<Item = FieldCheck>,
    require_future: bool,
) -> bool {
    let mut found_future = false;
    for check in checks {
        match check {
            FieldCheck::Valid => {}
            FieldCheck::FutureShape => found_future = true,
            FieldCheck::Invalid => return false,
        }
    }
    !require_future || found_future
}

fn access_checks(acc: &Map<String, Value>) -> Option<[FieldCheck; 3]> {
    let (read, write, extensions) = (acc.get("read")?, acc.get("write")?, acc.get("extensions")?);
    Some([
        check_value(read, is_valid_schema_set, is_structured_map_or_list),
        check_value(write, is_valid_schema_set, is_structured_map_or_list),
        check_value(extensions, is_valid_extensions, is_future_extensions),
    ])
}

fn access_has_future_shape(value: &Value) -> bool {
    value
        .as_object()
        .and_then(access_checks)
        .is_some_and(|checks| combine_field_checks(checks, true))
}

fn delegation_has_unknown_fields(value: &Value) -> bool {
    value.as_object().is_some_and(|m| {
        m.keys()
            .any(|k| !KNOWN_DELEGATION_FIELDS.contains(&k.as_str()))
            && m.get("delegate_key").is_none_or(Value::is_string)
            && m.get("root_sig").is_none_or(Value::is_string)
            && m.get("app_id").is_none_or(|v| v.is_null() || v.is_string())
    })
}

fn access_has_unknown_fields(value: &Value) -> bool {
    value.as_object().is_some_and(|m| {
        m.keys().any(|k| !KNOWN_ACCESS_FIELDS.contains(&k.as_str()))
            && access_checks(m).is_some_and(|checks| combine_field_checks(checks, false))
    })
}

fn check_optional_field(
    obj: &Map<String, Value>,
    name: &str,
    matches_current: impl FnOnce(&Value) -> bool,
    matches_future: impl FnOnce(&Value) -> bool,
) -> FieldCheck {
    let Some(value) = obj.get(name).filter(|v| !v.is_null()) else {
        return FieldCheck::Valid;
    };
    check_value(value, matches_current, matches_future)
}

fn optional_field_checks(obj: &Map<String, Value>, allow_unknown_nested: bool) -> [FieldCheck; 8] {
    [
        check_optional_field(
            obj,
            "dependencies",
            |v| serde_json::from_value::<Dependencies>(v.clone()).is_ok(),
            is_structured_map_or_list,
        ),
        check_optional_field(
            obj,
            "publisher_delegation",
            |v| serde_json::from_value::<PublisherDelegation>(v.clone()).is_ok(),
            |v| {
                v.as_array()
                    .is_some_and(|a| !a.is_empty() && a.iter().all(is_nonempty_object))
                    || (allow_unknown_nested && delegation_has_unknown_fields(v))
            },
        ),
        check_optional_field(
            obj,
            "access",
            |v| serde_json::from_value::<Access>(v.clone()).is_ok(),
            |v| {
                access_has_future_shape(v) || (allow_unknown_nested && access_has_unknown_fields(v))
            },
        ),
        check_optional_field(
            obj,
            "indexers",
            |v| serde_json::from_value::<Vec<String>>(v.clone()).is_ok(),
            is_structured_map_or_list,
        ),
        check_optional_field(obj, "indexer", Value::is_boolean, |v| {
            is_nonempty_object(v) || is_nonempty_str(v)
        }),
        check_optional_field(obj, "audience", Value::is_string, |v| {
            is_nonempty_object(v)
                || v.as_array().is_some_and(|a| {
                    !a.is_empty()
                        && a.iter()
                            .all(|e| is_nonempty_str(e) || is_nonempty_object(e))
                })
        }),
        check_optional_field(
            obj,
            "outbox_format_version",
            |v| serde_json::from_value::<u32>(v.clone()).is_ok(),
            is_future_outbox_version,
        ),
        check_optional_field(obj, "description", Value::is_string, |_| false),
    ]
}

pub(super) fn optional_fields_allow_quarantine(obj: &Map<String, Value>) -> bool {
    combine_field_checks(optional_field_checks(obj, true), false)
}

pub(super) fn has_unrecognized_future_field_shape(obj: &Map<String, Value>) -> bool {
    core_known_fields_present_and_typed(obj)
        && combine_field_checks(optional_field_checks(obj, false), true)
}

pub(crate) fn check_release_identities(
    apps: &[crate::ListEntry],
    releases: &[crate::ListEntry],
) -> Result<(), String> {
    #[derive(PartialEq, Eq)]
    struct ReleaseIdentity<'a> {
        source: &'a str,
        sha: &'a str,
        publisher_key: &'a str,
    }
    let mut identities: std::collections::BTreeMap<(&str, &str), (ReleaseIdentity<'_>, bool)> =
        std::collections::BTreeMap::new();
    for entry in apps.iter().chain(releases) {
        let versioned = entry
            .dependencies
            .as_ref()
            .is_some_and(crate::Dependencies::is_versioned);
        let key = (entry.app_id.as_str(), entry.app_version.as_str());
        let identity = ReleaseIdentity {
            source: entry.source.as_str(),
            sha: entry.sha.as_str(),
            publisher_key: entry.publisher_key.as_str(),
        };
        if let Some((old_identity, old_versioned)) = identities.get_mut(&key) {
            if (*old_versioned || versioned) && *old_identity != identity {
                return Err(
                    "one app version names different source or publisher identities".into(),
                );
            }
            *old_versioned |= versioned;
        } else {
            identities.insert(key, (identity, versioned));
        }
    }
    Ok(())
}

pub(crate) fn validate_entry_fields(
    list_version: u32,
    entry: &crate::ListEntry,
    channel: &str,
    api: u32,
) -> Result<(), String> {
    use crate::DependencyRequirements as _;
    if entry.channel != channel
        || entry.api_version != api
        || entry.status != "listed"
        || !crate::valid_app_id(&entry.app_id)
        || !crate::valid_app_version(&entry.app_version)
        || !valid_sha(&entry.sha)
        || !valid_source(&entry.source)
        || entry.outbox_format_version == Some(0)
        || entry.publisher_account.is_empty()
        || entry
            .audience
            .as_deref()
            .is_some_and(|v| v != "public" && v != "private")
        || entry
            .access
            .as_ref()
            .is_some_and(|a| !crate::access_well_formed(a))
    {
        return Err("registry list has an invalid app entry".into());
    }
    entry.dependency_requirements()?;
    if entry.indexer == Some(false)
        || entry
            .indexers
            .as_ref()
            .is_some_and(|ids| !crate::valid_dependencies(&entry.app_id, ids))
    {
        return Err("invalid signed indexer declaration".into());
    }
    if list_version == 1
        && entry
            .dependencies
            .as_ref()
            .is_some_and(crate::Dependencies::is_versioned)
    {
        return Err("versioned dependencies require registry list version 2".into());
    }
    if list_version == 1 && entry.publisher_delegation.is_some() {
        return Err("delegated publisher signatures require registry list version 2".into());
    }
    Ok(())
}

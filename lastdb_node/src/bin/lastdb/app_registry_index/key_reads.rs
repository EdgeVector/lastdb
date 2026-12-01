//! One read through every field an installed app's manifest marks as an
//! alternate key or as sorted.
//!
//! The reads are what the app itself sends: `/v1/read` with `via`, on the app
//! socket, under the app's own id and grant. Each read has a limit of 1 and
//! asks for keys only. An empty page is success. A refusal is the answer this
//! exists for: on 2026-11-30 a build refused every one of these reads with
//! `alternate key is not declared` while each app's probe still passed.
//!
//! Nothing here writes. `lastdb app status --check` runs it, and `lastdb
//! upgrade` runs it before the stop and again on the new build.

use std::path::{Path, PathBuf};
use std::time::Duration;

use schema_types::FieldValueType;
use serde_json::{json, Value};

use super::managed::{self, ManagedReceipt};
use super::{valid_app_id, RECEIPT_FILE};

const TIMEOUT: Duration = Duration::from_secs(10);
/// A hash no app writes, for a text field. The read asks whether the key is
/// served, not for a record. Another type gets the smallest valid value of it.
const PROBE_HASH: &str = "lastdb-app-check";
/// `/v1/read` takes at most 64 reads in one list.
const MAX_READS: usize = 64;

/// One marked field of one schema that an installed app may read through.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyRead {
    pub(crate) schema: String,
    pub(crate) key: String,
    /// A sorted field takes no hash: its read is every record.
    pub(crate) sorted: bool,
    /// The hash the probe sends: a valid value of the field's declared type.
    pub(crate) hash: String,
}

/// A valid hash text for a field of this type. `OneOf` takes its first type
/// that is not Null; a type that is not a valid key type gets the probe text.
fn probe_hash(kind: &FieldValueType) -> &'static str {
    match kind {
        FieldValueType::Boolean => "false",
        FieldValueType::Integer => "0",
        FieldValueType::Date => "1970-01-01",
        FieldValueType::DateTime => "1970-01-01T00:00:00Z",
        FieldValueType::OneOf(kinds) => kinds
            .iter()
            .find(|k| **k != FieldValueType::Null)
            .map_or(PROBE_HASH, probe_hash),
        _ => PROBE_HASH,
    }
}

/// The probe hash of one field of a manifest entry: its type is in the field
/// object (`type`) or in `field_types`.
fn field_probe(entry: &Value, field: &str) -> String {
    let declared = [
        &entry["fields"][field]["type"],
        &entry["field_types"][field],
    ];
    declared
        .into_iter()
        .find_map(|kind| serde_json::from_value::<FieldValueType>(kind.clone()).ok())
        .map_or(PROBE_HASH, |kind| probe_hash(&kind))
        .to_owned()
}

/// One installed app: its id, its folder under the apps root and its receipt.
pub(crate) struct Installed {
    pub(crate) app: String,
    pub(crate) root: PathBuf,
    pub(crate) receipt: ManagedReceipt,
}

/// Every app with an install receipt under the apps root, in name order. A
/// folder without a readable receipt is not an installed app.
pub(crate) fn installed() -> Vec<Installed> {
    let Ok(apps_root) = managed::apps_root() else {
        return Vec::new();
    };
    let Ok(entries) = std::fs::read_dir(&apps_root) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for entry in entries.flatten() {
        let Ok(app) = entry.file_name().into_string() else {
            continue;
        };
        let root = entry.path();
        if !valid_app_id(&app) || !root.join("current").join(RECEIPT_FILE).is_file() {
            continue;
        }
        if let Ok(receipt) = managed::receipt(&root.join("current")) {
            found.push(Installed { app, root, receipt });
        }
    }
    found.sort_by(|a, b| a.app.cmp(&b.app));
    found
}

/// The fields the manifest of the active version marks as an alternate key or as sorted, for the
/// schemas the app's signed access lets it read. An app that declares no
/// LastDB access has none: it is not served on the app socket.
pub(crate) fn declared(root: &Path, receipt: &ManagedReceipt) -> Result<Vec<KeyRead>, String> {
    let Some(access) = receipt.listing.access.as_ref() else {
        return Ok(Vec::new());
    };
    let readable = access.read.registration_value();
    let path = root.join("current/source/lastdb-app.json");
    let raw = std::fs::read(&path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let manifest: Value = serde_json::from_slice(&raw)
        .map_err(|e| format!("{} is not valid JSON: {e}", path.display()))?;
    let mut keys = Vec::new();
    for entry in manifest["schemas"].as_array().into_iter().flatten() {
        let Some(name) = entry["name"].as_str() else {
            continue;
        };
        // A bare manifest name is declared under the app id.
        let schema = if name.contains('/') {
            name.to_owned()
        } else {
            format!("{}/{name}", receipt.app_id)
        };
        let may_read = match &readable {
            Value::String(_) => true,
            Value::Array(names) => names.iter().any(|n| n.as_str() == Some(schema.as_str())),
            _ => false,
        };
        if !may_read {
            continue;
        }
        // A field object carries the mark in `alternate_key` or `sorted`; the
        // stored form lists it in `field_keys`.
        let marked = |mark: &Value| match (&mark["alternate_key"], &mark["sorted"]) {
            (Value::Null | Value::Bool(false), Value::Null) => None,
            (_, sorted) => Some(!sorted.is_null()),
        };
        for list in [&entry["fields"], &entry["field_keys"]] {
            for (field, mark) in list.as_object().into_iter().flatten() {
                if let Some(sorted) = marked(mark) {
                    keys.push(KeyRead {
                        schema: schema.clone(),
                        key: field.clone(),
                        sorted,
                        hash: field_probe(entry, field),
                    });
                }
            }
        }
        if let Some(field_keys) = entry["field_keys"].as_object() {
            for (field, mark) in field_keys {
                let is_sorted = !mark["sorted"].is_null();
                let is_alt =
                    mark["alternate_key"] == Value::Bool(true) || mark["alternate_key"].is_object();
                if is_sorted || is_alt {
                    let hash = is_alt.then(|| probe_hash_for(entry["field_types"][field].as_str()));
                    keys.push(KeyRead {
                        schema: schema.clone(),
                        key: field.clone(),
                        hash,
                    });
                }
            }
        }
    }
    Ok(keys)
}

/// One `via` read for each key, in lists of at most 64. The answer for each
/// key, in order: `None` when the node served the read, or the refusal.
pub(crate) fn read_each(
    home: &Path,
    app: &str,
    keys: &[KeyRead],
) -> Result<Vec<Option<String>>, String> {
    let socket = home
        .join("data")
        .join(lastdb_node::lastdb_uds::APP_SOCKET_FILE_NAME);
    let headers = format!("X-LastDB-App: {app}\r\nContent-Type: application/json\r\n");
    let mut answers = Vec::with_capacity(keys.len());
    for chunk in keys.chunks(MAX_READS) {
        let reads: Vec<Value> = chunk
            .iter()
            .map(|k| {
                let range = if k.sorted {
                    json!({})
                } else {
                    json!({ "hash": k.hash })
                };
                json!({ "schema": k.schema, "via": k.key, "range": range,
                        "limit": 1, "keys_only": true })
            })
            .collect();
        let body = serde_json::to_vec(&json!({ "reads": reads })).map_err(|e| e.to_string())?;
        let request = crate::uds_client::build_post_request("/v1/read", &headers, &body);
        let raw = crate::uds_client::request_with_timeout(&socket, &request, TIMEOUT)?;
        let reply = crate::uds_client::parse_json_response(&raw, "app read")?;
        let results = reply["results"]
            .as_array()
            .filter(|results| results.len() == chunk.len())
            .ok_or("the app read reply does not hold one result for each read")?;
        for result in results {
            answers.push(result.get("error").map(|error| {
                error["message"]
                    .as_str()
                    .map_or_else(|| error.to_string(), str::to_owned)
            }));
        }
    }
    Ok(answers)
}

/// The keys of `keys` the node refuses now, each with the refusal.
pub(crate) fn refused(
    home: &Path,
    app: &str,
    keys: &[KeyRead],
) -> Result<Vec<(KeyRead, String)>, String> {
    let answers = read_each(home, app, keys)?;
    Ok(keys
        .iter()
        .zip(answers)
        .filter_map(|(key, answer)| answer.map(|refusal| (key.clone(), refusal)))
        .collect())
}

/// One line for the keys the node refuses: the first three, then a count.
pub(crate) fn describe(app: &str, refused: &[(KeyRead, String)]) -> String {
    let mut shown: Vec<String> = refused
        .iter()
        .take(3)
        .map(|(key, refusal)| format!("{} through {} ({refusal})", key.schema, key.key))
        .collect();
    if refused.len() > shown.len() {
        shown.push(format!("and {} more", refused.len() - shown.len()));
    }
    format!(
        "{app}: the node refuses {} of the app's reads through a marked field: {}",
        refused.len(),
        shown.join("; ")
    )
}

/// `lastdb app status --check`: every field the manifest marks as a key is served.
pub(crate) fn check(root: &Path, home: &Path, receipt: &ManagedReceipt) -> Result<(), String> {
    let keys = declared(root, receipt)?;
    if keys.is_empty() {
        return Ok(());
    }
    let refused = refused(home, &receipt.app_id, &keys)?;
    if refused.is_empty() {
        Ok(())
    } else {
        Err(describe(&receipt.app_id, &refused))
    }
}

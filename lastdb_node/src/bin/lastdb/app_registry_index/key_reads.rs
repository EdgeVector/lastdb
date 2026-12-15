//! One read through every field an installed app's manifest marks as an
//! alternate key or as sorted.
//!
//! The reads are what the app itself sends: `/app/v6/read` with `via`, on the app
//! socket, under the app's own id and grant. Each read has a limit of 1 and
//! asks for keys only. An empty page is success. A refusal is the answer this
//! exists for: on 2026-11-30 a build refused every one of these reads with
//! `alternate key is not declared` while each app's probe still passed.
//!
//! Nothing here writes. `lastdb app status --check` runs it, and `lastdb
//! upgrade` runs it before the stop and again on the new build.

use crate::app_registry_index::managed::ReceiptExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use app_identity_crypto::SchemaSet;
use lastdb_api::range::{Range, RangeAll, RangeSorted};
use lastdb_api::read::{ReadByRange, ReadItem, ReadRequest, ReadResult};
use lastdb_api::{SchemaFieldValueType, SchemaName};

use super::managed::{self, InstallReceipt};
use super::{valid_app_id, RECEIPT_FILE};

const TIMEOUT: Duration = Duration::from_secs(15);
/// A hash no app writes, for a text field. The read asks whether the key is
/// served, not for a record. Another type gets the smallest valid value of it.
const PROBE_HASH: &str = "lastdb-app-check";
/// `/app/v6/read` takes at most 64 reads in one list.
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
fn probe_hash(kind: &SchemaFieldValueType) -> &'static str {
    match kind {
        SchemaFieldValueType::Boolean => "false",
        SchemaFieldValueType::Integer => "0",
        SchemaFieldValueType::Date => "1970-01-01",
        SchemaFieldValueType::DateTime => "1970-01-01T00:00:00Z",
        SchemaFieldValueType::OneOf(kinds) => kinds
            .iter()
            .find(|k| **k != SchemaFieldValueType::Null)
            .map_or(PROBE_HASH, probe_hash),
        _ => PROBE_HASH,
    }
}

/// One installed app: its id, its folder under the apps root and its receipt.
pub(crate) struct Installed {
    pub(crate) app: String,
    pub(crate) root: PathBuf,
    pub(crate) receipt: InstallReceipt,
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
pub(crate) fn declared(
    root: &Path,
    receipt: &InstallReceipt,
) -> Result<Vec<KeyRead>, String> {
    let Some(access) = receipt.entry().access else {
        return Ok(Vec::new());
    };
    let source = root.join("current/source");
    let manifest = super::managed_manifest::load_manifest(&source)
        .map_err(|e| format!("{}: {e}", source.join("lastdb-app.json").display()))?;
    let mut keys = Vec::new();
    for entry in &manifest.schemas {
        // A bare manifest name is declared under the app id.
        let schema = if entry.name.contains('/') {
            entry.name.clone()
        } else {
            format!("{}/{}", receipt.app_id, entry.name)
        };
        let may_read = match &access.read {
            SchemaSet::All(_) => true,
            SchemaSet::Named(names) => names.contains_key(&schema),
        };
        if !may_read {
            continue;
        }
        // `field_keys` marks a field as an alternate key or as sorted.
        for (field, mark) in &entry.field_keys {
            if mark.alternate_key.is_none() && mark.sorted.is_none() {
                continue;
            }
            keys.push(KeyRead {
                schema: schema.clone(),
                key: field.clone(),
                sorted: mark.sorted.is_some(),
                hash: entry
                    .field_types
                    .get(field)
                    .map_or(PROBE_HASH, probe_hash)
                    .to_owned(),
            });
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
    let socket = match crate::app_run::resolve_app_paths(home, app, app, None, false) {
        Ok(paths) if paths.bound => paths.socket,
        Ok(_) => home.join(lastdb_node::lastdb_uds::APP_SOCKET_FILE_NAME),
        Err(err) => return Err(err),
    };
    let client = crate::uds_client::Client::at(socket)
        .timeout(TIMEOUT)
        .header(lastdb_api::limits::headers::X_LASTDB_APP, app.to_owned());
    let mut answers = Vec::with_capacity(keys.len());
    for chunk in keys.chunks(MAX_READS) {
        let reads: Vec<ReadItem> = chunk
            .iter()
            .map(|k| {
                let range = if k.sorted {
                    Range::Sorted(RangeSorted {
 kind: lastdb_api::RangeKindSorted,
 })
                } else {
                    Range::All(RangeAll {
 kind: lastdb_api::RangeKindAll,
                        hash: k.hash.clone(),
                    })
                };
                ReadItem::ByRange(ReadByRange {
 kind: lastdb_api::ReadKindRange,
                    database: None,
                    schema: SchemaName(k.schema.clone()),
                    range,
                    via: Some(k.key.clone()),
                    limit: Some(1),
                    cursor: None,
                    keys_only: Some(true),
                    file: None,
                    file_dir: None,
                })
            })
            .collect();
        let reply = client
            .call::<lastdb_api::route::ReadRoute>(&ReadRequest { reads })
            .map_err(|e| format!("app read: {}", crate::uds_client::describe(&e)))?;
        if reply.results.len() != chunk.len() {
            return Err("the app read reply does not hold one result for each read".into());
        }
        for result in reply.results {
            answers.push(match result {
                ReadResult::Error(envelope) => Some(envelope.error.message),
                ReadResult::Records(_) | ReadResult::Keys(_) => None,
            });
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
pub(crate) fn check(
    root: &Path,
    home: &Path,
    receipt: &InstallReceipt,
) -> Result<(), String> {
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

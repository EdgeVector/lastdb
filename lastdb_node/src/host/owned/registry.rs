//! Durable registry of owned database identity, separate from each store.

use std::collections::HashSet;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use disk_format::dto_home::{DatabaseRegistryFile, RegistryEntryFile};
use serde::Deserialize;

use super::{Entry, OwnedError, ReadKey};

pub(super) const FORMAT: u32 = disk_format::versions::REGISTRY_FORMAT;
const REGISTRY_DIR: &str = disk_format::layout::DATABASES_DIR;
const REGISTRY_FILE: &str = disk_format::layout::REGISTRY_FILE;
const REGISTRY_LIMIT: usize = 1024 * 1024;

/// One database of this node's registry. `default`: it is the one a request reaches when
/// it names none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RegisteredDatabase {
    pub id: String,
    pub name: Option<String>,
    pub default: bool,
}

pub(crate) struct RegistryFile {
    pub format: u32,
    pub default_id: String,
    pub databases: Vec<Entry>,
}

#[derive(Deserialize)]
struct FormatHeader {
    format: u32,
}

/// Read-only check that an existing home matches this build's layout and registry format.
pub(crate) fn preflight_home(home: &Path) -> Result<(), String> {
    if home
        .join(disk_format::layout::DATABASE_DATA_DIR)
        .join(fold_db::storage::disk_pack::NODE_MARKER)
        .exists()
        || home
            .join(disk_format::layout::RETIRED_RECEIVED_DATABASES_DIR)
            .exists()
    {
        return Err("unsupported home layout: start a fresh home and copy the data once".into());
    }
    read(home).map(|_| ())
}

/// The registry of `home`, or a fresh one. The personal database of a home is
/// the one its node seed names, so a registry whose owner row is another
/// database is refused. A home that was made before that rule is not converted.
pub(crate) fn load(home: &Path, node_seed: &[u8; 32]) -> Result<RegistryFile, String> {
    let owner = crate::personal_identity::database_id(node_seed);
    match read(home)? {
        Some(file) => check(file, &owner),
        None => Ok(fresh(owner)),
    }
}

/// The row of the default database, then each other usable derived row.
pub(crate) fn registered_databases(home: &Path) -> Vec<RegisteredDatabase> {
    let Some(file) = read(home).ok().flatten() else {
        return Vec::new();
    };
    if file.format != FORMAT || require_id(&file.default_id).is_err() {
        return Vec::new();
    }
    let Some(default_row) = file
        .databases
        .iter()
        .find(|entry| entry.id == file.default_id)
        .and_then(|entry| accept_registered(entry, true))
    else {
        return Vec::new();
    };
    let mut rows = vec![default_row];
    for entry in &file.databases {
        if entry.id == file.default_id {
            continue;
        }
        let Some(row) = accept_registered(entry, false) else {
            continue;
        };
        if rows.iter().any(|existing| existing.id == row.id) {
            continue;
        }
        rows.push(row);
    }
    rows
}

fn accept_registered(row: &Entry, default: bool) -> Option<RegisteredDatabase> {
    require_id(&row.id).ok()?;
    if !matches!(row.read_key, ReadKey::Derived) {
        return None;
    }
    Some(RegisteredDatabase {
        id: row.id.clone(),
        name: row.name.clone(),
        default,
    })
}

pub(crate) fn read(home: &Path) -> Result<Option<RegistryFile>, String> {
    let Some(bytes) =
        crate::profile::private_fs::read_limited(&registry_path(home), REGISTRY_LIMIT)
            .map_err(|error| format!("read database registry: {error}"))?
    else {
        return Ok(None);
    };
    let header: FormatHeader = serde_json::from_slice(&bytes)
        .map_err(|error| format!("invalid database registry: {error}"))?;
    if header.format != FORMAT {
        return Err("unsupported database registry format".into());
    }
    let wire: DatabaseRegistryFile = serde_json::from_slice(&bytes)
        .map_err(|error| format!("invalid database registry: {error}"))?;
    Ok(Some(RegistryFile {
        format: wire.format,
        default_id: wire.default_id,
        databases: wire
            .databases
            .into_iter()
            .map(|row| Entry {
                id: row.id,
                name: row.name,
                read_key: row.read_key,
                relay: row.relay,
            })
            .collect(),
    }))
}

pub(super) struct WriteError {
    pub renamed: bool,
    message: String,
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

pub(crate) fn write(home: &Path, registry: &RegistryFile) -> Result<(), WriteError> {
    let dir = home.join(REGISTRY_DIR);
    std::fs::create_dir_all(&dir)
        .map_err(|error| WriteError::unchanged(format!("create database registry dir: {error}")))?;
    let path = dir.join(REGISTRY_FILE);
    let temporary = dir.join(format!("{REGISTRY_FILE}.tmp.{}", std::process::id()));
    let wire = DatabaseRegistryFile {
        format: registry.format,
        default_id: registry.default_id.clone(),
        databases: registry
            .databases
            .iter()
            .map(|row| RegistryEntryFile {
                id: row.id.clone(),
                name: row.name.clone(),
                read_key: row.read_key.clone(),
                spec: None,
                relay: row.relay.clone(),
            })
            .collect(),
    };
    let bytes = serde_json::to_vec_pretty(&wire)
        .map_err(|error| WriteError::unchanged(format!("encode database registry: {error}")))?;
    if let Err(error) = write_temp(&temporary, &bytes) {
        let _ = std::fs::remove_file(&temporary);
        return Err(WriteError::unchanged(error));
    }
    if let Err(error) = std::fs::rename(&temporary, &path) {
        let _ = std::fs::remove_file(&temporary);
        return Err(WriteError::unchanged(format!(
            "rename database registry: {error}"
        )));
    }
    std::fs::File::open(&dir)
        .and_then(|file| file.sync_all())
        .map_err(|error| WriteError::renamed(format!("sync database registry dir: {error}")))?;
    Ok(())
}

fn write_temp(temporary: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    opts.mode(disk_format::layout::PRIVATE_FILE_MODE);
    let mut file = opts
        .open(temporary)
        .map_err(|error| format!("write database registry: {error}"))?;
    file.write_all(bytes)
        .map_err(|error| format!("write database registry: {error}"))?;
    file.sync_all()
        .map_err(|error| format!("sync database registry: {error}"))
}

impl WriteError {
    fn unchanged(message: String) -> Self {
        Self {
            renamed: false,
            message,
        }
    }

    fn renamed(message: String) -> Self {
        Self {
            renamed: true,
            message,
        }
    }
}

/// A fresh database id and the seed of the key whose verifying key is that id.
/// Only a database that signs its own birth keeps the seed, and only until then.
pub(super) fn fresh_db_key(
    used: &HashSet<String>,
) -> Result<(String, zeroize::Zeroizing<[u8; 32]>), OwnedError> {
    for _ in 0..8 {
        let mut seed = zeroize::Zeroizing::new([0u8; 32]);
        rand::RngCore::fill_bytes(&mut rand::thread_rng(), seed.as_mut());
        let key = app_identity_crypto::SigningKey::from_bytes(&seed);
        let id = app_identity_crypto::hex_lower(&key.verifying_key().to_bytes());
        if require_id(&id).is_ok() && !used.contains(&id) {
            return Ok((id, seed));
        }
    }
    Err(OwnedError::Unavailable)
}

pub(crate) fn validate_create(name: &str) -> Result<(), OwnedError> {
    if crate::profile::valid_database_name(name) {
        Ok(())
    } else {
        Err(OwnedError::InvalidName)
    }
}

/// The row of the default database as the file holds it.
pub(super) fn default_row(id: String) -> Entry {
    Entry {
        id,
        name: Some("personal".to_owned()),
        read_key: ReadKey::Derived,
        relay: None,
    }
}

fn fresh(owner_id: String) -> RegistryFile {
    RegistryFile {
        format: FORMAT,
        default_id: owner_id.clone(),
        databases: vec![default_row(owner_id)],
    }
}

pub(crate) fn check(file: RegistryFile, owner_id: &str) -> Result<RegistryFile, String> {
    if file.format != FORMAT {
        return Err("unsupported database registry format".into());
    }
    require_id(&file.default_id)?;
    if file.default_id != owner_id {
        return Err("the personal database of this home does not come from its identity key; start a fresh home and copy the data once".into());
    }
    let mut ids = HashSet::new();
    let mut names = HashSet::new();
    let mut saw_default = false;
    for entry in &file.databases {
        require_id(&entry.id)?;
        if !ids.insert(entry.id.clone()) {
            return Err(format!("database {} has a duplicate identity", entry.id));
        }
        if entry.id == file.default_id {
            saw_default = true;
            if entry.name.as_deref() != Some("personal")
                || !matches!(entry.read_key, ReadKey::Derived)
            {
                return Err("database registry owner is not the personal database".into());
            }
            if !names.insert("personal".to_owned()) {
                return Err(format!("database {} has a duplicate identity", entry.id));
            }
        } else {
            accept_entry(entry, &mut names)?;
        }
    }
    if !saw_default {
        return Err("database registry has no default entry".into());
    }
    Ok(file)
}

fn accept_entry(entry: &Entry, names: &mut HashSet<String>) -> Result<(), String> {
    if let Some(name) = &entry.name {
        if !crate::profile::valid_database_name(name) {
            return Err(format!("database {name} has an invalid name"));
        }
        if !names.insert(name.clone()) {
            return Err(format!("database {} has a duplicate identity", entry.id));
        }
    }
    match &entry.read_key {
        ReadKey::Derived => {
            if entry.name.is_none() {
                return Err(format!("owned database {} has no name", entry.id));
            }
            Ok(())
        }
        ReadKey::Given { key, owner, link } => check_given(&entry.id, key, owner, link),
    }
}

fn check_given(id: &str, key: &str, owner: &str, link: &str) -> Result<(), String> {
    let key_bytes =
        decode_lower_hex_32(key).ok_or_else(|| format!("database {id} has an invalid read key"))?;
    if key_bytes == [0u8; 32] {
        return Err(format!("database {id} has a zero read key"));
    }
    mutation_log::NodeKey::from_hex(owner)
        .map_err(|_| format!("database {id} has an invalid owner"))?;
    let opened =
        crate::share_link::open(link).map_err(|_| format!("database {id} has an invalid link"))?;
    if opened.database_id() != id
        || opened.publisher_hex() != owner
        || opened.content_key() != &key_bytes
    {
        return Err(format!("database {id} link does not match its entry"));
    }
    Ok(())
}

fn decode_lower_hex_32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    fold_db::hex::hex_decode_array::<32>(text)
}

fn require_id(id: &str) -> Result<(), String> {
    mutation_log::DatabaseId::from_hex(id)
        .map(|_| ())
        .map_err(|_| format!("database id {id} is not a 64-hex database id"))
}

fn registry_path(home: &Path) -> PathBuf {
    home.join(REGISTRY_DIR).join(REGISTRY_FILE)
}

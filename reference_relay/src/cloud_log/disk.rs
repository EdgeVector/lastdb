//! What Direct Sync keeps under `<data-dir>/cloud-log`: one record for each database and each
//! owner, the objects, and one lease for each object.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use app_identity_crypto::hex_lower;
use cloud_log_storage::{
    GrantRegistration, SnapshotPlace, StreamEnd, WriteBegin, WriteReceipt, WriteTarget,
};
use mutation_log::{verify_creation, DatabaseId, Grantee, NodeKey, Role, SignedEntry};
use relay_protocol::error_fields;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::fs;
use tokio::sync::Mutex;

use crate::error::{ApiError, ApiResult};
use crate::grant_index::GrantIndex;
use crate::store::atomic_write;

/// The Direct Sync state of one database.
#[derive(Default, Serialize, Deserialize)]
pub(super) struct Database {
    /// Absent for a database whose creation is in the log of the older routes.
    pub(super) creation: Option<SignedEntry>,
    pub(super) prefix: Option<String>,
    pub(super) epoch: u64,
    /// The last complete snapshot, while the one of `prefix` is still to come.
    pub(super) snapshot: Option<SnapshotPlace>,
    pub(super) drops: u64,
    pub(super) grants: Vec<GrantRegistration>,
}

/// One object that a node asked to upload, or a directory file that this relay wrote.
#[derive(Serialize, Deserialize)]
pub(super) struct Lease {
    pub(super) request: WriteBegin,
    /// The node that uploads it. `None` for a directory file.
    pub(super) writer: Option<String>,
    /// Set when the object arrived and everything that follows from it is done.
    pub(super) receipt: Option<WriteReceipt>,
}

pub(crate) struct CloudLog {
    root: PathBuf,
    pub(super) lock: Mutex<()>,
}

fn failed() -> ApiError {
    ApiError::unavailable(error_fields::DATA_DIR)
}

async fn read_json<T: DeserializeOwned>(path: &Path) -> ApiResult<Option<T>> {
    match fs::read(path).await {
        Ok(raw) => serde_json::from_slice(&raw).map(Some).map_err(|_| failed()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(_) => Err(failed()),
    }
}

async fn write(path: &Path, bytes: &[u8]) -> ApiResult<()> {
    let parent = path.parent().ok_or_else(failed)?;
    fs::create_dir_all(parent).await.map_err(|_| failed())?;
    atomic_write(path, bytes).await
}

async fn write_json<T: Serialize>(path: &Path, value: &T) -> ApiResult<()> {
    write(path, &serde_json::to_vec(value).map_err(|_| failed())?).await
}

async fn remove(path: &Path) -> ApiResult<()> {
    match fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(_) => Err(failed()),
    }
}

impl CloudLog {
    pub(crate) fn new(data_dir: &Path) -> Self {
        Self {
            root: data_dir.join("cloud-log"),
            lock: Mutex::new(()),
        }
    }

    fn database_path(&self, id: &str) -> PathBuf {
        self.root.join("databases").join(format!("{id}.json"))
    }

    pub(super) async fn database(&self, id: &str) -> ApiResult<Database> {
        Ok(read_json(&self.database_path(id))
            .await?
            .unwrap_or_default())
    }

    pub(super) async fn save_database(&self, id: &str, row: &Database) -> ApiResult<()> {
        write_json(&self.database_path(id), row).await
    }

    fn owner_path(&self, owner: &NodeKey) -> PathBuf {
        let name = format!("{}.json", owner.to_hex());
        self.root.join("owners").join(name)
    }

    pub(super) async fn locator(&self, owner: &NodeKey) -> ApiResult<Option<String>> {
        read_json(&self.owner_path(owner)).await
    }

    pub(super) async fn bind_locator(&self, owner: &NodeKey, locator: &str) -> ApiResult<()> {
        write_json(&self.owner_path(owner), &locator).await
    }

    /// The file of an object. `None` unless every part of the key is a plain name.
    pub(super) fn object_path(&self, key: &str) -> Option<PathBuf> {
        let plain = |part: &str| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        };
        key.split('/')
            .all(plain)
            .then(|| self.root.join("objects").join(key))
    }

    pub(super) async fn object(&self, key: &str) -> ApiResult<Option<Vec<u8>>> {
        match fs::read(self.object_path(key).ok_or_else(failed)?).await {
            Ok(raw) => Ok(Some(raw)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(_) => Err(failed()),
        }
    }

    pub(super) async fn object_bytes(&self, key: &str) -> ApiResult<Option<u64>> {
        match fs::metadata(self.object_path(key).ok_or_else(failed)?).await {
            Ok(found) => Ok(Some(found.len())),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(_) => Err(failed()),
        }
    }

    pub(super) async fn write_object(&self, key: &str, bytes: &[u8]) -> ApiResult<()> {
        write(&self.object_path(key).ok_or_else(failed)?, bytes).await
    }

    /// Move a received file to its key, unless the key is taken. `false` when it is.
    pub(super) async fn adopt_object(&self, key: &str, part: &Path) -> ApiResult<bool> {
        let path = self.object_path(key).ok_or_else(failed)?;
        let parent = path.parent().ok_or_else(failed)?;
        fs::create_dir_all(parent).await.map_err(|_| failed())?;
        match fs::hard_link(part, &path).await {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => Ok(false),
            Err(_) => Err(failed()),
        }
    }

    pub(super) async fn parts_dir(&self) -> ApiResult<PathBuf> {
        let dir = self.root.join("parts");
        fs::create_dir_all(&dir).await.map_err(|_| failed())?;
        Ok(dir)
    }

    /// The leases of a database, or of an owner for its inventory, share one folder.
    fn leases_dir(&self, scope: &str) -> PathBuf {
        self.root.join("leases").join(scope)
    }

    fn lease_path(&self, scope: &str, key: &str) -> PathBuf {
        let name = hex_lower(&Sha256::digest(key.as_bytes()));
        self.leases_dir(scope).join(format!("{name}.json"))
    }

    pub(super) async fn lease(&self, scope: &str, key: &str) -> ApiResult<Option<Lease>> {
        read_json(&self.lease_path(scope, key)).await
    }

    pub(super) async fn save_lease(&self, scope: &str, key: &str, row: &Lease) -> ApiResult<()> {
        write_json(&self.lease_path(scope, key), row).await
    }

    /// At most `limit` leases of `database` after the name `after`, and the last name when more
    /// follow.
    pub(super) async fn leases(
        &self,
        database: &str,
        after: Option<&str>,
        limit: usize,
    ) -> ApiResult<(Vec<Lease>, Option<String>)> {
        let mut names = Vec::new();
        let mut entries = match fs::read_dir(self.leases_dir(database)).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok((Vec::new(), None)),
            Err(_) => return Err(failed()),
        };
        while let Some(entry) = entries.next_entry().await.map_err(|_| failed())? {
            let name = entry.file_name();
            let Some(name) = name.to_str().and_then(|name| name.strip_suffix(".json")) else {
                continue;
            };
            if after.is_none_or(|after| name > after) {
                names.push(name.to_owned());
            }
        }
        names.sort_unstable();
        let more = names.len() > limit;
        names.truncate(limit);
        let mut rows = Vec::with_capacity(names.len());
        for name in &names {
            let path = self.leases_dir(database).join(format!("{name}.json"));
            rows.extend(read_json(&path).await?);
        }
        Ok((rows, names.pop().filter(|_| more)))
    }

    /// Remove the named objects with their leases. Absent ones are already gone.
    pub(super) async fn remove_objects(
        &self,
        database: &str,
        locator: &str,
        prefix: Option<&str>,
        targets: &[WriteTarget],
    ) -> ApiResult<(u64, u64)> {
        let (mut dropped, mut released) = (0, 0);
        for target in targets {
            let key = target
                .key_at(locator, prefix)
                .map_err(|_| ApiError::invalid("direct_r2.target"))?;
            let Some(lease) = self.lease(database, key.as_str()).await? else {
                continue;
            };
            remove(&self.object_path(key.as_str()).ok_or_else(failed)?).await?;
            if let Some(end) = key.stream_end() {
                remove(&self.object_path(end.as_str()).ok_or_else(failed)?).await?;
            }
            remove(&self.lease_path(database, key.as_str())).await?;
            dropped += 1;
            released += lease.request.bytes;
        }
        Ok((dropped, released))
    }

    /// Replace the end file at `key` with what `next` makes of it. `None` leaves it as it is.
    pub(super) async fn change_stream_end(
        &self,
        key: &str,
        next: impl FnOnce(Option<StreamEnd>) -> Option<StreamEnd>,
    ) -> ApiResult<()> {
        let path = self.object_path(key).ok_or_else(failed)?;
        match next(read_json(&path).await?) {
            Some(end) => write_json(&path, &end).await,
            None => Ok(()),
        }
    }
}

/// Fold one registered grant into the index that admits every request.
pub(super) fn index_grant(
    index: &mut GrantIndex,
    database: &DatabaseId,
    grant: &GrantRegistration,
) -> ApiResult<()> {
    let invalid = || ApiError::invalid("direct_r2.grant");
    let grantee = if grant.grantee == "any" {
        Grantee::Any
    } else {
        Grantee::Member(NodeKey::from_hex(&grant.grantee).map_err(|_| invalid())?)
    };
    let role = Role::parse(grant.role.wire()).ok_or_else(invalid)?;
    index.raise(database, grantee, role, grant.until_ms);
    Ok(())
}

/// Add the creations and grants that Direct Sync holds to the index of a relay that starts.
pub(crate) async fn load_grants(data_dir: &Path, index: &mut GrantIndex) {
    let Ok(mut entries) = fs::read_dir(data_dir.join("cloud-log/databases")).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let path = entry.path();
        let id = path.file_stem().and_then(|name| name.to_str());
        let Some(id) = id.and_then(|id| DatabaseId::from_hex(id).ok()) else {
            continue;
        };
        let Ok(Some(row)) = read_json::<Database>(&path).await else {
            continue;
        };
        if let Some(Ok(creation)) = row.creation.map(|entry| verify_creation(&id, &entry)) {
            index.install_creation(id, creation);
        }
        for grant in &row.grants {
            let _ = index_grant(index, &id, grant);
        }
    }
}

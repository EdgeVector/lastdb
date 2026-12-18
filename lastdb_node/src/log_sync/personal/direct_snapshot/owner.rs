//! A durable cut for an enrolled owner. The device publishes immutable ciphertext
//! and two signed facts. It never prepares a mutable object or a directory PUT.
use super::{db_key, hex_lower, SnapshotScope};
use crate::log_sync::direct_r2::{
    capture_owner_snapshot, facts, persist_new, CapturedOwnerSnapshot, DevPaths, DirectRead,
    DirectWriter, Fetch,
};
use cloud_log_storage::{
    directory::{stream_tag, AnnouncementKind},
    LatestSnapshot, OwnedDatabase, StreamRegistry, WriteCondition, WriteTarget,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, path::Path};

const LIMIT: u64 = 4 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct Part {
    target: WriteTarget,
    upload_id: String,
    bytes: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
pub(in crate::log_sync) struct Plan {
    owner: String,
    database: String,
    parts: Vec<Part>,
    stream: String,
    registration: Vec<u8>,
    snapshot: LatestSnapshot,
    completion: Vec<u8>,
}

pub(in crate::log_sync) async fn stage(
    host: &crate::host::Host,
    id: &str,
    roster: &StreamRegistry,
    paths: &DevPaths,
    path: &Path,
) -> Result<Plan, String> {
    roster.validate()?;
    let [writer] = roster.streams.as_slice() else {
        return Err("initial snapshot needs one writer".into());
    };
    let seed = zeroize::Zeroizing::new(host.keypair.secret_key_bytes());
    let scope = SnapshotScope::from_seed(&seed);
    let error = "invalid direct R2 publication journal";
    if let Some(bytes) = crate::offline_home::read_private_named(path, LIMIT * 6, error, error)? {
        let plan: Plan = serde_json::from_slice(&bytes).map_err(|_| error)?;
        if plan.owner != scope.locator
            || plan.database != id
            || plan.stream != writer.stream
            || plan.snapshot.creation_id != roster.creation_id
            || plan.snapshot.generation != roster.generation
            || plan.snapshot.revision != 1
        {
            return Err(error.into());
        }
        return Ok(plan);
    }
    let cut = capture_owner_snapshot(
        host,
        id,
        roster,
        &paths.cursor_file,
        &paths.bundle_journal,
        1,
    )
    .await?
    .ok_or("direct R2 snapshot is not ready")?;
    let plan = prepare(&scope, id, &cut, roster, writer)?;
    if !persist_new(path, &new_id(), &plan)? {
        return Err("direct R2 publication journal appeared concurrently".into());
    }
    Ok(plan)
}

fn new_id() -> String {
    hex_lower(&rand::random::<[u8; 32]>())
}

fn prepare(
    scope: &SnapshotScope<'_>,
    id: &str,
    cut: &CapturedOwnerSnapshot,
    roster: &StreamRegistry,
    writer: &cloud_log_storage::RegisteredStream,
) -> Result<Plan, String> {
    let manifest = cut.manifest();
    let total = manifest
        .files
        .iter()
        .try_fold(0_u64, |n, f| n.checked_add(f.bytes));
    if manifest.files.len() > 32
        || total.is_none_or(|n| n > LIMIT)
        || manifest.cursors.iter().any(|c| {
            c.next_bundle_index != cloud_log_storage::FIRST_BUNDLE_INDEX
                || c.last_entry_id.is_some()
        })
    {
        return Err("invalid initial direct R2 snapshot bounds or positions".into());
    }
    let owned = OwnedDatabase {
        database_id: id.to_owned(),
        creation_id: roster.creation_id.clone(),
    };
    let (path, bytes, snapshot) = scope.prepare_cut(&owned, cut, roster, None, |_, _, _| false)?;
    let mut seen = BTreeSet::new();
    let mut parts = Vec::new();
    for file in &manifest.files {
        let (object, ciphertext) = scope.prepare_file(id, &snapshot.generation, cut.cut(), file)?;
        if !seen.insert(object.as_str().to_owned()) {
            continue;
        }
        let target = WriteTarget::SnapshotFile {
            database_id: id.to_owned(),
            generation: snapshot.generation.clone(),
            file_id: object
                .as_str()
                .rsplit('/')
                .next()
                .ok_or("missing snapshot file ID")?
                .to_owned(),
        };
        if target.key(&scope.locator)? != object {
            return Err("wrong snapshot path".into());
        }
        parts.push(Part {
            target,
            upload_id: new_id(),
            bytes: ciphertext,
        });
    }
    let target = WriteTarget::Manifest {
        database_id: id.to_owned(),
        generation: snapshot.generation.clone(),
        manifest_id: snapshot.manifest_id.clone(),
    };
    if target.key(&scope.locator)? != path {
        return Err("wrong manifest path".into());
    }
    parts.push(Part {
        target,
        upload_id: new_id(),
        bytes,
    });
    let key = db_key(scope.seed, id)?;
    let registration = facts::seal_registration(
        &scope.signer,
        &key,
        &scope.locator,
        id,
        &snapshot.creation_id,
        &snapshot.generation,
        writer,
    )?;
    let completion = facts::seal_snapshot(&scope.signer, &key, &scope.locator, id, &snapshot)?;
    Ok(Plan {
        owner: scope.locator.clone(),
        database: id.to_owned(),
        parts,
        stream: writer.stream.clone(),
        registration,
        snapshot,
        completion,
    })
}

impl Plan {
    pub(in crate::log_sync) async fn publish(
        &self,
        writer: &DirectWriter,
        reader: &DirectRead,
    ) -> Result<(), String> {
        self.snapshot.validate()?;
        if writer.owner_locator() != self.owner || !(2..=33).contains(&self.parts.len()) {
            return Err("wrong initial R2 publication scope".into());
        }
        for (index, part) in self.parts.iter().enumerate() {
            let final_part = index + 1 == self.parts.len();
            let valid = match &part.target {
                WriteTarget::SnapshotFile { generation, .. } => {
                    !final_part && *generation == self.snapshot.generation
                }
                WriteTarget::Manifest {
                    generation,
                    manifest_id,
                    ..
                } => {
                    final_part
                        && *generation == self.snapshot.generation
                        && *manifest_id == self.snapshot.manifest_id
                        && self.snapshot.manifest_bytes == part.bytes.len() as u64
                        && self.snapshot.manifest_sha256 == hex_lower(&Sha256::digest(&part.bytes))
                }
                _ => false,
            };
            if !valid || part.target.database_id() != Some(self.database.as_str()) {
                return Err("invalid direct R2 immutable upload".into());
            }
            let key = part.target.key(&self.owner)?;
            writer
                .put_exact(
                    part.target.clone(),
                    WriteCondition::CreateOnly,
                    &part.upload_id,
                    &part.bytes,
                )
                .await?
                .into_receipt()?;
            match reader.get(&key, part.bytes.len()).await? {
                Fetch::Found(data) if data.bytes == part.bytes => {}
                _ => return Err("direct R2 snapshot dependency unavailable".into()),
            }
        }
        let kind = AnnouncementKind::Register {
            stream_tag: stream_tag(&self.stream)?,
        };
        writer
            .publish_fact(&self.database, kind.clone(), &self.registration)
            .await?;
        writer
            .wait_fact(reader, &self.database, &kind, &self.registration)
            .await?;
        let kind = AnnouncementKind::Snapshot {
            generation: self.snapshot.generation.clone(),
            manifest_id: self.snapshot.manifest_id.clone(),
            manifest_sha256: self.snapshot.manifest_sha256.clone(),
            manifest_bytes: self.snapshot.manifest_bytes,
            revision: self.snapshot.revision,
        };
        writer
            .publish_fact(&self.database, kind.clone(), &self.completion)
            .await?;
        writer
            .wait_fact(reader, &self.database, &kind, &self.completion)
            .await?;
        if self.snapshot.revision == 1 {
            writer
                .wait_fact(
                    reader,
                    &self.database,
                    &AnnouncementKind::Inventory,
                    &self.completion,
                )
                .await?;
        }
        Ok(())
    }
}

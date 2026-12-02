//! Recover the existing relay's derived heads and admission state from LastDB log rows.

use lastdb_app_client::{Read, Record, READS_PER_REQUEST};
use mutation_log::{verify_birth, DatabaseId, SignedEntry};
use serde_json::Value;
use tokio::task;

use super::{sequence, storage_error, with_cursor, LastdbLog, SCHEMA};
use crate::error::ApiResult;
use crate::grant_index::GrantIndex;
use crate::grant_load;
use crate::heads::{self, FloorFile, Heads};
use crate::segment;
use crate::store::{is_hex64, LogStream};

impl LastdbLog {
    pub(crate) async fn restore(&self) -> ApiResult<(Heads, GrantIndex)> {
        let client = self.client.clone();
        let keys = task::spawn_blocking(move || {
            let mut keys = Vec::new();
            let mut next = None;
            loop {
                let read = with_cursor(Read::key_list(SCHEMA), next.as_deref());
                let page = client
                    .read(&[read])
                    .map_err(|_| storage_error())?
                    .pop()
                    .ok_or_else(storage_error)?
                    .into_keys()
                    .map_err(|_| storage_error())?;
                keys.extend(page.keys);
                next = page.next_cursor;
                if next.is_none() {
                    return Ok::<_, crate::error::ApiError>(keys);
                }
            }
        })
        .await
        .map_err(|_| storage_error())??;
        let mut keys = keys;
        keys.sort_unstable_by(|a, b| (&a.hash, &a.range).cmp(&(&b.hash, &b.range)));
        let heads = Heads::default();
        let mut grants = GrantIndex::default();
        let mut pending_grants = Vec::new();
        for batch in keys.chunks(READS_PER_REQUEST) {
            let reads = batch
                .iter()
                .map(|key| Read::key(SCHEMA, key.clone()))
                .collect();
            for page in self.read(reads).await? {
                let row = page.records.into_iter().next().ok_or_else(storage_error)?;
                self.restore_row(&heads, &mut grants, &mut pending_grants, &row)
                    .await?;
            }
        }
        for entry in pending_grants {
            grant_load::apply_verified_grant(&mut grants, &entry);
        }
        Ok((heads, grants))
    }

    async fn restore_row(
        &self,
        heads: &Heads,
        grants: &mut GrantIndex,
        pending: &mut Vec<SignedEntry>,
        row: &Record,
    ) -> ApiResult<()> {
        let bucket = row.key.hash.as_deref().ok_or_else(storage_error)?;
        let bytes = self.decode(&row.record).await?;
        if bucket.starts_with("grant:") {
            pending.push(serde_json::from_slice(&bytes).map_err(|_| storage_error())?);
            return Ok(());
        }
        let (db, writer, device) = stream_parts(bucket)?;
        let seq = sequence(&row.key)?;
        if seq == 0 {
            let floor: FloorFile = serde_json::from_slice(&bytes).map_err(|_| storage_error())?;
            heads.set_floor(db, writer, device, floor.seq, floor.hash);
        } else {
            let value: Value = serde_json::from_slice(&bytes).map_err(|_| storage_error())?;
            if let Some(span) = segment::span(&value)? {
                heads.record_segment(db, writer, device, span);
            } else {
                heads.record(db, writer, device, seq, heads::hash_of(&value)?);
                match value.get("kind").and_then(Value::as_str) {
                    Some("birth") => {
                        let db = DatabaseId::from_hex(db).map_err(|_| storage_error())?;
                        let entry = serde_json::from_value(value).map_err(|_| storage_error())?;
                        let birth = verify_birth(&db, &entry).map_err(|_| storage_error())?;
                        grants.install_birth(db, birth);
                    }
                    Some("grant") => {
                        pending.push(serde_json::from_value(value).map_err(|_| storage_error())?)
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }
}

fn stream_parts(hash: &str) -> ApiResult<(&str, &str, &str)> {
    let mut parts = hash.split(':');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(db), Some(writer), Some(device), None)
            if [db, writer, device].into_iter().all(is_hex64) =>
        {
            Ok((db, writer, device))
        }
        _ => Err(storage_error()),
    }
}

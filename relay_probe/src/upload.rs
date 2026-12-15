//! Upload: creation, read, write and submit grants (the write grant ends soon), a member proposal,
//! ~300 MiB of blobs, a direct entry that names each blob as a file, then `heads`; then the grant
//! checks, the write grant's end and the never-granted calls.
//!
//! The owner_role writes through two device streams of one node key, as two owner devices do.
//! Blobs are generated and uploaded in parallel (`blob.put` before `log.append`), then the entries
//! that name them are chained in order and appended.

use std::sync::Arc;
use std::time::Instant;

use futures::stream::{self, StreamExt, TryStreamExt};
use mutation_log::{DatabaseId, DeviceHead, Hex32, NodeKey, Role, StreamId, StreamKind};
use rand::RngCore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::chain::{data_body, Chain, Owner};
use crate::grants::{self, Scene};
use crate::identity::{new_stream, now_ms, Actor};
use crate::ledger::Ledger;
use crate::relay::{BlobPutTiming, RelayClient};

/// How long the `write` member's grant lasts. Its proposal is signed and stored
/// right after the grants, well within it.
const MEMBER_GRANT_MS: u64 = 45_000;
/// The most bytes of one blob. 300 MiB go up as 7 blobs.
const BLOB_BYTES: u64 = 45 * 1024 * 1024;

pub struct UploadPlan {
    pub relay_url: String,
    pub total_bytes: u64,
    pub concurrency: usize,
    /// Node granted `read`; it reads the database back.
    pub reader: NodeKey,
    /// Where the database and each committed blob are recorded for the cleanup.
    pub ledger: Ledger,
}

pub struct UploadReport {
    pub database_id: DatabaseId,
    pub owner: NodeKey,
    /// The owner_role's first device stream; it holds the grants.
    pub root_device: StreamId,
    pub secs: f64,
    /// Digest and length of each blob, in upload order.
    pub blobs: Vec<(Hex32, u64)>,
    /// HTTP status from a never-granted node's append and read (must be 403).
    pub nongrantee_http_status: u16,
    /// Wall time of the blob puts alone, all blobs, `concurrency` at once.
    pub blobs_secs: f64,
    /// One object per blob: its size and the time of begin, the presigned PUT and commit, with
    /// every try of the PUT. It says which upload made a slow run slow.
    pub blob_puts: Vec<Value>,
}

struct PutBlob {
    index: u64,
    blob_id: Hex32,
    size: u64,
    timing: BlobPutTiming,
}

impl PutBlob {
    fn report(&self) -> Value {
        json!({
            "index": self.index,
            "bytes": self.size,
            "begin_secs": self.timing.begin_secs,
            "put_secs": self.timing.put_secs,
            "commit_secs": self.timing.commit_secs,
            "attempts": crate::transfer::put_attempts_json(&self.timing.attempts),
        })
    }
}

pub async fn bootstrap(http: &reqwest::Client, plan: &UploadPlan) -> Result<UploadReport, String> {
    let started = Instant::now();
    let owner = Actor::generate();
    let [member_actor, submit_actor, read_actor] = [(); 3].map(|()| Actor::generate());
    let creation = plan.ledger.mint(&owner);
    let owner_role = Owner {
        actor: owner,
        database_id: creation.database_id,
    };
    let mut chain_a = Chain::new(new_stream());
    let mut chain_b = Chain::new(new_stream());
    let client = |chain: &Chain| {
        RelayClient::new(
            &plan.relay_url,
            http,
            &owner_role.actor,
            creation.database_id,
            chain.stream,
        )
    };
    let (client_a, client_b) = (client(&chain_a), client(&chain_b));

    let member_until = now_ms() + MEMBER_GRANT_MS;
    let opening = [
        owner_role.creation(&creation)?,
        owner_role.grant_read(&mut chain_a, plan.reader)?,
        owner_role.grant_until(&mut chain_a, member_actor.signer, Role::Write, member_until)?,
        owner_role.grant_submit(&mut chain_a, submit_actor.signer)?,
        owner_role.grant_read(&mut chain_a, read_actor.signer)?,
    ];
    client_a.append(&opening).await?;
    let scene = Scene {
        http,
        relay_url: &plan.relay_url,
        database_id: creation.database_id,
        owner: owner_role.actor.signer,
        root_device: chain_a.stream,
    };
    let member =
        grants::propose_as_member(&scene, member_actor, &submit_actor, &read_actor).await?;

    let count = plan.total_bytes.div_ceil(BLOB_BYTES).max(1);
    let (puts, blobs_secs) = put_blobs(&client_a, plan, count).await?;

    let mut entries_a = Vec::new();
    let mut entries_b = Vec::new();
    for put in &puts {
        let body = data_body(
            StreamKind::Direct,
            &format!("file-{}", put.index),
            b"sealed bytes",
            Some(put.blob_id),
        );
        if put.index.is_multiple_of(2) {
            entries_b.push(owner_role.data(&mut chain_b, body)?);
        } else {
            entries_a.push(owner_role.data(&mut chain_a, body)?);
        }
    }
    let tips: Vec<DeviceHead> = [chain_a.tip(), chain_b.tip()]
        .into_iter()
        .flatten()
        .collect();
    entries_a.push(owner_role.heads(&mut chain_a, tips)?);
    client_b.append(&entries_b).await?;
    client_a.append(&entries_a).await?;
    let secs = started.elapsed().as_secs_f64();
    grants::expect_grant_rules(&scene, &owner_role, &mut chain_a).await?;
    grants::expect_ended(&scene, &member, member_until).await?;
    let nongrantee_http_status = grants::expect_nongrantee(&scene).await?;

    Ok(UploadReport {
        database_id: creation.database_id,
        owner: owner_role.actor.signer,
        root_device: chain_a.stream,
        secs,
        blobs: puts.iter().map(|put| (put.blob_id, put.size)).collect(),
        nongrantee_http_status,
        blobs_secs,
        blob_puts: puts.iter().map(PutBlob::report).collect(),
    })
}

/// Every blob, `plan.concurrency` at once, sorted by index, and the wall time they took.
async fn put_blobs(
    client: &RelayClient,
    plan: &UploadPlan,
    count: u64,
) -> Result<(Vec<PutBlob>, f64), String> {
    let started = Instant::now();
    let mut puts: Vec<PutBlob> = stream::iter(0..count)
        .map(|index| {
            let size = BLOB_BYTES.min(plan.total_bytes.max(1) - index * BLOB_BYTES);
            put_blob(client, &plan.ledger, index, size)
        })
        .buffer_unordered(plan.concurrency)
        .try_collect()
        .await?;
    puts.sort_by_key(|put| put.index);
    Ok((puts, started.elapsed().as_secs_f64()))
}

/// Generate `size` random bytes (no two blobs share a digest) and put them.
async fn put_blob(
    client: &RelayClient,
    ledger: &Ledger,
    index: u64,
    size: u64,
) -> Result<PutBlob, String> {
    let len = usize::try_from(size).map_err(|_| "blob size over usize")?;
    let (blob, digest) = tokio::task::spawn_blocking(move || {
        let mut bytes = vec![0u8; len];
        rand::thread_rng().fill_bytes(&mut bytes);
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        (Arc::<[u8]>::from(bytes), digest)
    })
    .await
    .map_err(|e| format!("blob worker: {e}"))?;
    let blob_id = Hex32::from_bytes(digest);
    let timing = client.blob_put_timed(&blob_id.to_hex(), blob).await?;
    ledger.blob(&client.database_hex, &blob_id.to_hex(), size);
    eprintln!(
        "blob {index}: {size} bytes, begin {:.3}s, put {:.3}s in {} tries, commit {:.3}s",
        timing.begin_secs,
        timing.put_secs,
        timing.attempts.len(),
        timing.commit_secs
    );
    Ok(PutBlob {
        index,
        blob_id,
        size,
        timing,
    })
}

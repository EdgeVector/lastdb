//! A shared database is trimmed and reclaimed like a personal one. Reference relay only: the step
//! restarts the relay, so it runs on a `reference_relay` process of its own (`--relay-bin`).
//!
//! The owner appends the birth on a stream of its own, then a grant, a sealed direct write and a
//! `heads` entry on a second stream; a member with a `write` grant appends two sealed direct
//! entries. One owner snapshot names every writer's streams. `log/trim` drops the grant, the
//! write, the heads and both member entries and keeps the birth. After a restart the member is
//! still admitted although its grant entry is gone (kept grants). `blob/drop` fences every
//! writer stream when a write grant exists, and the file goes.
//!
//! Real nodes prove the same sweep with real snapshots (`shared_database_proof.py`, step 8 and 9).
//! They cannot restart the relay under a deployed service, and a node never reads a stream from 1
//! after its own trim, so those two checks live here.

use std::path::Path;

use bytes::Bytes;
use mutation_log::{
    data_record, Hex32, NodeKey, Role, SignedEntry, SnapshotBody, SnapshotThrough, StreamId,
    StreamKind, SEALED_NAMESPACE,
};
use relay_protocol::{BlobDrop, BlobDropRequest, StreamPosition};
use sha2::{Digest, Sha256};

use crate::chain::{Chain, Publisher};
use crate::grants::http_status;
use crate::identity::{new_device_id, now_ms, Actor, DbBirth};
use crate::relay::RelayClient;
use crate::spawn::SpawnedRelay;

/// A signer and one of its device streams.
struct Stream {
    signer: Publisher,
    chain: Chain,
}

impl Stream {
    fn new(actor: &Actor, database_id: mutation_log::DatabaseId) -> Self {
        Self {
            signer: Publisher {
                actor: actor.clone(),
                database_id,
            },
            chain: Chain::new(new_device_id()),
        }
    }

    fn sealed(&mut self, stream: StreamKind, key: &str) -> Result<SignedEntry, String> {
        let body = data_record(stream, SEALED_NAMESPACE, key, b"sealed bytes");
        self.signer.data(&mut self.chain, body)
    }

    fn client(&self, http: &reqwest::Client, base_url: &str) -> RelayClient {
        RelayClient::new(
            base_url,
            http,
            &self.signer.actor,
            self.signer.database_id,
            self.chain.device_id,
        )
    }

    /// The head of the stream as a snapshot names it.
    fn through(&self, publisher: NodeKey) -> Result<SnapshotThrough, String> {
        let head = self.chain.head().ok_or("a stream with no entry")?;
        let stream = StreamId {
            node_key: self.signer.actor.node_key,
            device_id: self.chain.device_id,
        };
        Ok(SnapshotThrough::new(
            publisher,
            stream,
            head.writer_seq,
            head.entry_hash,
            head.lamport,
        ))
    }

    /// The head of the stream as `blob/drop` names it.
    fn position(&self) -> Result<StreamPosition, String> {
        Ok(StreamPosition {
            writer_key: None,
            device_id: self.chain.device_id.to_hex(),
            writer_seq: self
                .chain
                .head()
                .ok_or("a stream with no entry")?
                .writer_seq,
        })
    }
}

pub async fn prove(http: &reqwest::Client, relay_bin: &Path, work: &Path) -> Result<(), String> {
    let mut relay = SpawnedRelay::spawn(relay_bin, work.join("trim-relay"))?;
    let owner = Actor::generate();
    let birth = DbBirth::generate(owner.node_key);
    let db = birth.database_id;
    let publisher = owner.node_key;
    let mut root = Stream::new(&owner, db);
    let mut work_stream = Stream::new(&owner, db);
    let mut snap = Stream::new(&owner, db);
    let mut member = Stream::new(&Actor::generate(), db);

    let birth_entry = root.signer.birth(&mut root.chain, &birth)?;
    let grant = work_stream.signer.grant_until(
        &mut work_stream.chain,
        member.signer.actor.node_key,
        Role::Write,
        now_ms() + 3_600_000,
    )?;
    let write = work_stream.sealed(StreamKind::Direct, "row")?;
    let tips = work_stream.chain.tip().into_iter().collect();
    let heads = work_stream.signer.heads(&mut work_stream.chain, tips)?;
    let member_writes = [
        member.sealed(StreamKind::Direct, "row")?,
        member.sealed(StreamKind::Direct, "row")?,
    ];
    let owner_client = root.client(http, &relay.base_url);
    owner_client
        .append(&[birth_entry, grant, write, heads])
        .await?;
    member
        .client(http, &relay.base_url)
        .append(&member_writes)
        .await?;

    // A file and the manifest of the snapshot, as blobs.
    let file_digest = put_blob(
        &owner_client,
        b"a file that no stored entry names after the snapshot",
    )
    .await?;
    let (manifest_digest, manifest_bytes) =
        put_empty_manifest(&owner_client, "relay-probe-trim").await?;

    // One owner snapshot names every writer's streams.
    let body = SnapshotBody {
        manifest_sha256: manifest_digest,
        manifest_bytes,
        through: vec![
            root.through(publisher)?,
            work_stream.through(publisher)?,
            member.through(publisher)?,
        ],
    };
    let snapshot = snap.signer.snapshot(&mut snap.chain, body)?;
    owner_client.append(std::slice::from_ref(&snapshot)).await?;

    let trimmed = owner_client.trim(&snap.chain.device_id.to_hex(), 1).await?;
    if !trimmed.done || trimmed.entries_deleted != 5 {
        return Err(format!(
            "trim answered done={} entries_deleted={}, expected true and 5 (grant, write, heads, two member writes)",
            trimmed.done, trimmed.entries_deleted
        ));
    }
    let births = owner_client
        .read(&publisher.to_hex(), &root.chain.device_id.to_hex(), 1)
        .await?;
    if !matches!(births.as_slice(), [SignedEntry::Birth { .. }]) {
        return Err(format!("the birth stream after the trim holds {births:?}"));
    }
    expect_trimmed(&owner_client, &work_stream).await?;
    expect_trimmed(&owner_client, &member).await?;
    after_trim(
        http,
        &mut relay,
        AfterTrim {
            db,
            file_digest,
            root: &root,
            work_stream: &work_stream,
            snap: &snap,
            member: &mut member,
        },
    )
    .await
}

/// Streams and digests the post-trim restart and blob.drop step needs.
struct AfterTrim<'a> {
    db: mutation_log::DatabaseId,
    file_digest: Hex32,
    root: &'a Stream,
    work_stream: &'a Stream,
    snap: &'a Stream,
    member: &'a mut Stream,
}

/// Kept grants still admit the member after a restart; blob.drop fences every writer.
async fn after_trim(
    http: &reqwest::Client,
    relay: &mut SpawnedRelay,
    scene: AfterTrim<'_>,
) -> Result<(), String> {
    relay.restart()?;
    let late = scene.member.sealed(StreamKind::Direct, "row")?;
    scene
        .member
        .client(http, &relay.base_url)
        .append(std::slice::from_ref(&late))
        .await
        .map_err(|e| format!("the member's append after the trim and a restart: {e}"))?;

    let owner_client = scene.root.client(http, &relay.base_url);
    let mut member_head = scene.member.position()?;
    member_head.writer_key = Some(scene.member.signer.actor.node_key.to_hex());
    let request = BlobDropRequest {
        database_id: scene.db.to_hex(),
        snapshot: scene.snap.position()?,
        heads: vec![
            scene.root.position()?,
            scene.work_stream.position()?,
            member_head,
        ],
        sha256: vec![scene.file_digest.to_hex()],
    };
    let dropped = owner_client.call::<BlobDrop>(&request).await?;
    if dropped.dropped != 1 || dropped.absent != 0 {
        return Err(format!(
            "blob.drop answered dropped={} absent={}, expected 1 and 0",
            dropped.dropped, dropped.absent
        ));
    }
    Ok(())
}

async fn put_empty_manifest(client: &RelayClient, upload_id: &str) -> Result<(Hex32, u64), String> {
    let manifest = relay_protocol::SnapshotManifest {
        version: Some(relay_protocol::MANIFEST_VERSION),
        upload_id: upload_id.to_owned(),
        files: Vec::new(),
    };
    let bytes =
        serde_json::to_vec(&manifest).map_err(|e| format!("encode snapshot manifest: {e}"))?;
    let digest = put_blob(client, &bytes).await?;
    Ok((digest, bytes.len() as u64))
}

/// A read of `stream` from sequence 1 after the trim must be 410 `trimmed`.
async fn expect_trimmed(client: &RelayClient, stream: &Stream) -> Result<(), String> {
    let writer = stream.signer.actor.node_key_hex();
    match client
        .read(&writer, &stream.chain.device_id.to_hex(), 1)
        .await
    {
        Err(e) if http_status(&e) == Some(410) && e.contains("trimmed") => Ok(()),
        other => Err(format!(
            "a read from 1 after the trim must be 410 trimmed: {other:?}"
        )),
    }
}

async fn put_blob(client: &RelayClient, bytes: &[u8]) -> Result<Hex32, String> {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    let sha256 = Hex32::from_bytes(digest);
    client
        .blob_put(&sha256.to_hex(), Bytes::copy_from_slice(bytes))
        .await?;
    Ok(sha256)
}

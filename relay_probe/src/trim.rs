//! A shared database is trimmed and reclaimed like a personal one. Reference relay only: the step
//! restarts the relay, so it runs on a `reference_relay` process of its own (`--relay-bin`).
//!
//! The owner appends the birth on a stream of its own, then a grant, a sealed direct write and a
//! `heads` entry on a second stream; a member with a `write` grant appends two sealed proposals.
//! One owner snapshot names every writer's streams. `log/trim` drops the grant, the write, the
//! heads and both proposals and keeps the birth. After a restart the member is still admitted
//! although its grant entry is gone. `blob/drop` names the publisher's streams, as for a personal
//! database, and the file goes.
//!
//! Real nodes prove the same sweep with real snapshots (`shared_database_proof.py`, step 8 and 9).
//! They cannot restart the relay under a deployed service, and a node never reads a stream from 1
//! after its own trim, so those two checks live here.

use std::path::Path;

use bytes::Bytes;
use mutation_log::{
    data_record, sign_entry, Hex32, NodeKey, Role, SignedEntry, SnapshotBody, SnapshotThrough,
    StreamId, StreamKind, SEALED_NAMESPACE,
};
use relay_protocol::{BlobDrop, BlobDropRequest, LogAppend, LogAppendRequest, StreamPosition};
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

pub async fn prove(
    http: &reqwest::Client,
    relay_bin: &Path,
    work: &Path,
    lastdb_socket: Option<&Path>,
) -> Result<(), String> {
    let data = work.join("trim-relay");
    let mut relay = match lastdb_socket {
        Some(socket) => {
            let socket = socket.to_str().ok_or("non-UTF-8 LastDB socket")?;
            SpawnedRelay::spawn_with(relay_bin, data, &["--lastdb-log-socket", socket])?
        }
        None => SpawnedRelay::spawn(relay_bin, data)?,
    };
    let owner = Actor::generate();
    let birth = DbBirth::generate(owner.node_key);
    let db = birth.database_id;
    let publisher = owner.node_key;
    let mut root = Stream::new(&owner, db);
    let mut work_stream = Stream::new(&owner, db);
    let mut snap = Stream::new(&owner, db);
    let mut member = Stream::new(&Actor::generate(), db);

    let birth_entry = root.signer.birth(&mut root.chain, &birth)?;
    let grant = trim_grant(&mut work_stream, &member, lastdb_socket.is_some())?;
    let write = if lastdb_socket.is_some() {
        let opaque = vec![42; 96 * 1024];
        let body = data_record(StreamKind::Direct, SEALED_NAMESPACE, "row", &opaque);
        work_stream.signer.data(&mut work_stream.chain, body)?
    } else {
        work_stream.sealed(StreamKind::Direct, "row")?
    };
    let initial_write = write.clone();
    let tips = work_stream.chain.tip().into_iter().collect();
    let heads = work_stream.signer.heads(&mut work_stream.chain, tips)?;
    let proposals = [
        member.sealed(StreamKind::Proposal, "row")?,
        member.sealed(StreamKind::Proposal, "row")?,
    ];
    let owner_client = root.client(http, &relay.base_url);
    owner_client
        .append(&[birth_entry, grant, write, heads])
        .await?;
    member
        .client(http, &relay.base_url)
        .append(&proposals)
        .await?;

    if lastdb_socket.is_some() {
        prove_duplicate(&owner_client, &work_stream, &initial_write).await?;
    }

    // A file and the manifest of the snapshot, as blobs.
    let file_digest = put_blob(
        &owner_client,
        b"a file that no stored entry names after the snapshot",
    )
    .await?;
    let manifest = br#"{"upload_id":"relay-probe-trim","files":[]}"#;
    let manifest_digest = put_blob(&owner_client, manifest).await?;

    // One owner snapshot names every writer's streams.
    let body = SnapshotBody {
        manifest_sha256: manifest_digest,
        manifest_bytes: manifest.len() as u64,
        through: vec![
            root.through(publisher)?,
            work_stream.through(publisher)?,
            member.through(publisher)?,
        ],
    };
    let snapshot = snap.signer.snapshot(&mut snap.chain, body)?;
    owner_client.append(std::slice::from_ref(&snapshot)).await?;

    let snapshot_device = snap.chain.device_id.to_hex();
    let trimmed = if lastdb_socket.is_some() {
        trim_racing_append(&owner_client, &mut work_stream, &snapshot_device).await?
    } else {
        owner_client.trim(&snapshot_device, 1).await?
    };
    check_trim(trimmed, &owner_client, &root, &work_stream, &member).await?;

    relay.restart()?;
    prove_after_restart(
        &relay,
        http,
        &root,
        &work_stream,
        &snap,
        &mut member,
        file_digest,
    )
    .await
}

fn trim_grant(owner: &mut Stream, member: &Stream, large: bool) -> Result<SignedEntry, String> {
    let mut grant = owner.signer.grant_until(
        &mut owner.chain,
        member.signer.actor.node_key,
        Role::Write,
        now_ms() + 3_600_000,
    )?;
    if large {
        // A relay accepts a signed grant with more cited heads than a normal node authors.
        // This envelope also uses the out-of-line storage path when the trim retains it.
        grant.header_mut().seen_heads = (0_u32..1200)
            .map(|n| {
                let mut hash = [0; 32];
                hash[..4].copy_from_slice(&n.to_be_bytes());
                Hex32::from_bytes(hash)
            })
            .collect();
        sign_entry(&mut grant, &owner.signer.actor.signing_key).map_err(|e| e.to_string())?;
        owner.chain.advance(&grant)?;
    }
    Ok(grant)
}

async fn trim_racing_append(
    owner: &RelayClient,
    work: &mut Stream,
    snapshot_device: &str,
) -> Result<relay_protocol::LogTrimAnswer, String> {
    let tail = work.sealed(StreamKind::Direct, "tail-during-trim")?;
    let (trimmed, appended) = tokio::join!(
        owner.trim(snapshot_device, 1),
        owner.append(std::slice::from_ref(&tail)),
    );
    appended?;
    let h = tail.header();
    let items = owner
        .read(&h.node_key.to_hex(), &h.device_id.to_hex(), h.writer_seq)
        .await?;
    if items.as_slice() != std::slice::from_ref(&tail) {
        return Err("append racing trim did not survive at the next position".into());
    }
    trimmed
}

async fn check_trim(
    trimmed: relay_protocol::LogTrimAnswer,
    owner: &RelayClient,
    root: &Stream,
    work: &Stream,
    member: &Stream,
) -> Result<(), String> {
    if !trimmed.done || trimmed.entries_deleted != 5 {
        return Err(format!("trim should remove five entries: {trimmed:?}"));
    }
    let births = owner
        .read(
            &root.signer.actor.node_key_hex(),
            &root.chain.device_id.to_hex(),
            1,
        )
        .await?;
    if !matches!(births.as_slice(), [SignedEntry::Birth { .. }]) {
        return Err("the birth stream changed after trim".into());
    }
    expect_trimmed(owner, work).await?;
    expect_trimmed(owner, member).await
}

async fn prove_duplicate(
    client: &RelayClient,
    stream: &Stream,
    entry: &SignedEntry,
) -> Result<(), String> {
    let raw = serde_json::to_value(entry).map_err(|e| e.to_string())?;
    let database = stream.signer.database_id.to_hex();
    let duplicate = client
        .call::<LogAppend>(&LogAppendRequest::entries(database, vec![raw]))
        .await?;
    if !duplicate.duplicate || duplicate.stored != 1 {
        return Err("identical oversized append was not acknowledged as a duplicate".into());
    }
    let writer = stream.signer.actor.node_key_hex();
    let read = client
        .read(
            &writer,
            &stream.chain.device_id.to_hex(),
            entry.header().writer_seq,
        )
        .await?;
    if read.first() != Some(entry) {
        return Err("the oversized signed entry did not round-trip".into());
    }
    Ok(())
}

async fn prove_after_restart(
    relay: &SpawnedRelay,
    http: &reqwest::Client,
    root: &Stream,
    work: &Stream,
    snap: &Stream,
    member: &mut Stream,
    file_digest: Hex32,
) -> Result<(), String> {
    let url = relay.base_url.as_str();
    let owner_client = root.client(http, url);
    expect_trimmed(&owner_client, work).await?;
    expect_trimmed(&owner_client, member).await?;
    // Admission survives the dropped grant entry across a restart.
    let late = member.sealed(StreamKind::Proposal, "row")?;
    member
        .client(http, url)
        .append(std::slice::from_ref(&late))
        .await
        .map_err(|e| format!("the member's append after the trim and restart: {e}"))?;
    let request = BlobDropRequest {
        database_id: work.signer.database_id.to_hex(),
        snapshot: snap.position()?,
        heads: vec![root.position()?, work.position()?],
        sha256: vec![file_digest.to_hex()],
    };
    let dropped = owner_client.call::<BlobDrop>(&request).await?;
    if dropped.dropped != 1 || dropped.absent != 0 {
        return Err(format!(
            "blob.drop after restart expected one drop: {dropped:?}"
        ));
    }
    Ok(())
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

async fn put_blob(client: &RelayClient, bytes: &'static [u8]) -> Result<Hex32, String> {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    let sha256 = Hex32::from_bytes(digest);
    client
        .blob_put(&sha256.to_hex(), Bytes::from_static(bytes))
        .await?;
    Ok(sha256)
}

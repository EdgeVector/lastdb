//! G. A shared database is trimmed and reclaimed like a personal one.
//!
//! On a reference relay of its own (it restarts it): the owner appends the birth on a stream of
//! its own, then a grant, a sealed direct write and a `heads` entry on a device stream; a member
//! with a `write` grant appends two sealed proposals. One owner snapshot names every writer's
//! streams. `log/trim` drops the grant, the write, the heads and both proposals and keeps the
//! birth. After a restart the member is still admitted although its grant entry is gone.
//! `blob/drop` names the publisher's streams, as for a personal database, and the file goes.

use std::fmt::Display;
use std::path::Path;

use app_identity_crypto::SigningKey;
use mutation_log::{
    author_data, author_grant, author_heads, author_snapshot, data_record, entry_hash, grant_until,
    AuthorCtx, DatabaseId, DeviceHead, Grantee, Hex32, Role, SignedEntry, SnapshotBody,
    SnapshotThrough, StreamHead, StreamId, StreamKind, SEALED_NAMESPACE,
};
use relay_protocol::{BlobDropRequest, StreamPosition};

use crate::device::{bootstrap_owner, now_ms, random_device_id, DbBirth, Device};
use crate::relay::{sha256_hex, RelayClient, RelayHandle};

/// One device stream and its head, for entries the relay stores and AcceptEntry never sees.
struct Chain {
    device: Device,
    db: DatabaseId,
    head: Option<StreamHead>,
}

impl Chain {
    fn new(device: Device, db: DatabaseId) -> Self {
        Self {
            device,
            db,
            head: None,
        }
    }

    fn sign<E: Display>(
        &mut self,
        at_ms: u64,
        author: impl FnOnce(&AuthorCtx, &SigningKey) -> Result<SignedEntry, E>,
    ) -> Result<SignedEntry, String> {
        let ctx = self
            .device
            .author_ctx(self.db, self.head, Vec::new(), Vec::new(), at_ms);
        let entry = author(&ctx, &self.device.signing_key).map_err(|e| e.to_string())?;
        self.head = Some(StreamHead {
            entry_hash: entry_hash(&entry).map_err(|e| e.to_string())?,
            writer_seq: entry.header().writer_seq,
            lamport: entry.header().lamport,
        });
        Ok(entry)
    }

    fn sealed(&mut self, at_ms: u64, stream: StreamKind, key: &str) -> Result<SignedEntry, String> {
        let body = data_record(stream, SEALED_NAMESPACE, key, b"sealed bytes");
        self.sign(at_ms, |ctx, sk| author_data(ctx, sk, body))
    }

    fn head(&self) -> Result<StreamHead, String> {
        self.head.ok_or_else(|| "a stream with no entry".to_owned())
    }

    fn position(&self, publisher: mutation_log::NodeKey) -> Result<SnapshotThrough, String> {
        let head = self.head()?;
        let stream = StreamId {
            node_key: self.device.node_key,
            device_id: self.device.device_id,
        };
        Ok(SnapshotThrough::new(
            publisher,
            stream,
            head.writer_seq,
            head.entry_hash,
            head.lamport,
        ))
    }

    fn at(&self, writer_key: Option<String>) -> Result<StreamPosition, String> {
        Ok(StreamPosition {
            writer_key,
            device_id: self.device.device_id_str(),
            writer_seq: self.head()?.writer_seq,
        })
    }
}

fn same_key(device: &Device) -> Device {
    Device {
        signing_key: device.signing_key.clone(),
        node_key: device.node_key,
        device_id: random_device_id(),
    }
}

/// The owner's three streams and the member's, after the appends before the snapshot.
struct Shared {
    owner: Device,
    birth_chain: Chain,
    work: Chain,
    snap: Chain,
    member: Chain,
    db_hex: String,
    t0: u64,
}

/// The birth alone on the owner's first stream; a grant, a sealed direct write and a `heads`
/// entry on a second; two sealed proposals of the member. All appended.
async fn seed(base_url: &str) -> Result<Shared, String> {
    let owner = Device::generate();
    let birth = DbBirth::generate(owner.node_key);
    let db = birth.database_id;
    let t0 = now_ms();
    let (_, birth_entry) = bootstrap_owner(&owner, &birth, t0)?;
    let birth_device = Device {
        device_id: owner.device_id,
        ..same_key(&owner)
    };
    let mut birth_chain = Chain::new(birth_device, db);
    birth_chain.head = Some(StreamHead {
        entry_hash: entry_hash(&birth_entry).map_err(|e| e.to_string())?,
        writer_seq: 1,
        lamport: birth_entry.header().lamport,
    });
    let mut work = Chain::new(same_key(&owner), db);
    let mut member = Chain::new(Device::generate(), db);

    let grant_body = grant_until(
        Grantee::Member(member.device.node_key),
        Role::Write,
        t0 + 3_600_000,
    );
    let grant = work.sign(t0 + 1, |ctx, sk| author_grant(ctx, sk, grant_body))?;
    let write = work.sealed(t0 + 2, StreamKind::Direct, "row")?;
    let tip = work.head()?;
    let tip = vec![DeviceHead {
        device_id: work.device.device_id,
        writer_seq: tip.writer_seq,
        entry_hash: tip.entry_hash,
    }];
    let heads_entry = work.sign(t0 + 3, |ctx, sk| author_heads(ctx, sk, tip))?;
    let proposals = vec![
        member.sealed(t0 + 4, StreamKind::Proposal, "row")?,
        member.sealed(t0 + 5, StreamKind::Proposal, "row")?,
    ];
    let db_hex = db.to_hex();
    RelayClient::new(base_url, &owner)
        .append(&db_hex, &[birth_entry, grant, write, heads_entry])
        .await?;
    RelayClient::new(base_url, &member.device)
        .append(&db_hex, &proposals)
        .await?;
    Ok(Shared {
        snap: Chain::new(same_key(&owner), db),
        owner,
        birth_chain,
        work,
        member,
        db_hex,
        t0,
    })
}

pub async fn run(relay: &RelayHandle, data_dir: &Path) -> Result<String, String> {
    let Some(own) = relay.spawn_sibling(data_dir.to_owned()) else {
        return Ok("skipped: needs a spawned reference_relay (it restarts it)".into());
    };
    let mut own = own?;
    let mut sh = seed(&own.base_url).await?;
    let publisher = sh.owner.node_key;
    let member_key = sh.member.device.node_key.to_hex();
    let db_hex = sh.db_hex.clone();

    // A file and the manifest of the snapshot, as blobs.
    let owner_client = RelayClient::new(&own.base_url, &sh.owner);
    let file = b"a file that no stored entry names after the snapshot".to_vec();
    let file_digest = put_blob(&owner_client, &db_hex, &file).await?;
    let manifest = br#"{"upload_id":"shared-trim","files":[]}"#.to_vec();
    let manifest_digest = put_blob(&owner_client, &db_hex, &manifest).await?;

    // One owner snapshot names every writer's streams.
    let body = SnapshotBody {
        manifest_sha256: Hex32::from_hex(&manifest_digest).map_err(|e| e.to_string())?,
        manifest_bytes: manifest.len() as u64,
        through: vec![
            sh.birth_chain.position(publisher)?,
            sh.work.position(publisher)?,
            sh.member.position(publisher)?,
        ],
    };
    let snapshot = sh
        .snap
        .sign(sh.t0 + 10, |ctx, sk| author_snapshot(ctx, sk, body))?;
    owner_client.append(&db_hex, &[snapshot]).await?;

    let trimmed = owner_client
        .trim(&db_hex, &sh.snap.device.device_id_str(), 1)
        .await?;
    if !trimmed.done || trimmed.entries_deleted != 5 {
        return Err(format!(
            "trim answered done={} entries_deleted={}, expected true and 5 (grant, write, heads, two proposals)",
            trimmed.done, trimmed.entries_deleted
        ));
    }
    let births = owner_client
        .read(
            &db_hex,
            &publisher.to_hex(),
            &sh.owner.device_id_str(),
            1,
            10,
        )
        .await?;
    if !matches!(births.as_slice(), [SignedEntry::Birth { .. }]) {
        return Err(format!("the birth stream after the trim holds {births:?}"));
    }
    expect_trimmed(&owner_client, &db_hex, &publisher.to_hex(), &sh.work.device).await?;
    expect_trimmed(&owner_client, &db_hex, &member_key, &sh.member.device).await?;

    // Admission survives the dropped grant entry across a restart.
    own.restart()?;
    let late = sh.member.sealed(sh.t0 + 20, StreamKind::Proposal, "row")?;
    RelayClient::new(&own.base_url, &sh.member.device)
        .append(&db_hex, std::slice::from_ref(&late))
        .await
        .map_err(|e| format!("the member's append after the trim and a restart: {e}"))?;

    // blob.drop names the publisher's streams, as for a personal database.
    let request = BlobDropRequest {
        database_id: db_hex,
        snapshot: sh.snap.at(None)?,
        heads: vec![sh.birth_chain.at(None)?, sh.work.at(None)?],
        sha256: vec![file_digest],
    };
    let dropped = RelayClient::new(&own.base_url, &sh.owner)
        .blob_drop(&request)
        .await?;
    if dropped.dropped != 1 || dropped.absent != 0 {
        return Err(format!(
            "blob.drop answered dropped={} absent={}, expected 1 and 0",
            dropped.dropped, dropped.absent
        ));
    }
    Ok("one owner snapshot over owner and member streams; trim dropped grant, write, heads and two proposals, kept the birth; member admitted after a restart; blob.drop with the publisher's streams".into())
}

async fn expect_trimmed(
    client: &RelayClient,
    db: &str,
    writer: &str,
    device: &Device,
) -> Result<(), String> {
    match client
        .read(db, writer, &device.device_id_str(), 1, 10)
        .await
    {
        Err(e) if e.contains("410") && e.contains("trimmed") => Ok(()),
        other => Err(format!(
            "a read from 1 after the trim must be 410 trimmed: {other:?}"
        )),
    }
}

async fn put_blob(client: &RelayClient, db: &str, bytes: &[u8]) -> Result<String, String> {
    let digest = sha256_hex(bytes);
    let len = bytes.len() as u64;
    let begin = client.blob_put_begin(db, &digest, len).await?;
    if let Some(upload) = begin.upload {
        client
            .blob_upload(&upload.url, &upload.headers, bytes)
            .await?;
    }
    client.blob_put_commit(db, &digest, len).await?;
    Ok(digest)
}

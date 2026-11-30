//! The admission table: every kind of caller tries every operation, and the relay must answer
//! as `mutation_log::admit` does.
//!
//! `admit` is the one rule of who may do what in a database, given its birth and its grants.
//! Both relays call it. This step holds no copy of the rule: for each case it asks `admit` with
//! the grants it signed, and then makes the call on the relay it was pointed at. A relay that
//! admits a call `admit` refuses, or refuses with HTTP 403 a call `admit` admits, fails the run.
//!
//! Callers: the owner, a `read`, a `submit` and a `write` member, a member whose `write` grant
//! has ended, a node key with no grant, and a node key with no grant in a database that has the
//! `any` read grant. Operations: read, deposit a proposal, deposit a direct entry, `blob.put`,
//! `log.trim` and `blob.drop`.
//!
//! The owner's `log.trim` and `blob.drop` name the birth entry where a snapshot belongs, so a
//! relay that admits them refuses the request for its content (HTTP 400 or 409, not 403) and
//! deletes nothing. The cleanup step and the shared trim step make the owner's real calls.

use bytes::Bytes;
use mutation_log::{
    admit, author_data, data_record, entry_hash, AuthorCtx, DatabaseId, DeviceId, GrantState,
    Hex32, NodeKey, Operation, Role, SignedEntry, StreamKind,
};
use relay_protocol::{BlobDrop, BlobDropRequest, StreamPosition};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::chain::{Chain, Publisher};
use crate::grants::{http_status, CLOCK_MARGIN_MS};
use crate::identity::{new_device_id, now_ms, random_32, Actor};
use crate::ledger::Ledger;
use crate::relay::RelayClient;

/// How long the grant that ends lasts: long enough for the relay to store it.
const ENDING_GRANT_MS: u64 = 3_000;
/// The length of the blob an admitted `blob.put` stores: one `random_32`.
const BLOB_BYTES: u64 = 32;
/// The operations of one caller, in the order they are tried.
const TRIED: [Tried; 6] = [
    Tried::Read,
    Tried::Proposal,
    Tried::Direct,
    Tried::BlobPut,
    Tried::Trim,
    Tried::BlobDrop,
];

#[derive(Clone, Copy)]
enum Tried {
    Read,
    Proposal,
    Direct,
    BlobPut,
    Trim,
    BlobDrop,
}

impl Tried {
    const fn name(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Proposal => "deposit_proposal",
            Self::Direct => "deposit_direct",
            Self::BlobPut => "blob_put",
            Self::Trim => "trim",
            Self::BlobDrop => "blob_drop",
        }
    }

    /// An admitted call of this operation is whole and must succeed. The others carry a
    /// request the relay refuses for its content once it has admitted the caller.
    const fn succeeds(self) -> bool {
        !matches!(self, Self::Trim | Self::BlobDrop)
    }
}

/// One database of the table: its owner's first stream and the grants the owner signed.
struct Database {
    database_id: DatabaseId,
    owner: NodeKey,
    root_device: DeviceId,
    grants: GrantState,
}

/// One caller of the table.
struct Caller {
    name: &'static str,
    actor: Actor,
    /// The grant the caller's proposal cites, as a member's node does.
    grant: Option<SignedEntry>,
}

struct Probe<'a> {
    http: &'a reqwest::Client,
    relay_url: &'a str,
    ledger: &'a Ledger,
}

/// Run the table. The report names every case with what `admit` said and what the relay
/// answered, and counts the blobs the admitted `blob.put` calls stored.
pub async fn prove(
    http: &reqwest::Client,
    relay_url: &str,
    ledger: &Ledger,
) -> Result<Value, String> {
    let probe = Probe {
        http,
        relay_url,
        ledger,
    };
    let mut cases = Vec::new();
    let mut stored = (0u64, 0u64);

    let owner = Actor::generate();
    let members = [
        ("read", Some(Role::Read)),
        ("submit", Some(Role::Submit)),
        ("write", Some(Role::Write)),
        ("no_grant", None),
    ];
    let ending = Actor::generate();
    let (mut database, mut callers, publisher, mut chain) = probe.open(&owner, &members).await?;
    let until_ms = now_ms() + ENDING_GRANT_MS;
    let ended_grant = publisher.grant_until(&mut chain, ending.node_key, Role::Write, until_ms)?;
    probe
        .client(&owner, &database, chain.device_id)
        .append(std::slice::from_ref(&ended_grant))
        .await?;
    note(&mut database.grants, &ended_grant);
    callers.insert(
        0,
        Caller {
            name: "owner",
            actor: owner,
            grant: None,
        },
    );
    for caller in &callers {
        probe
            .try_all(&database, caller, &mut cases, &mut stored)
            .await?;
    }
    let wait = until_ms.saturating_sub(now_ms()) + CLOCK_MARGIN_MS;
    tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
    let ended = Caller {
        name: "ended_write",
        actor: ending,
        grant: Some(ended_grant),
    };
    probe
        .try_all(&database, &ended, &mut cases, &mut stored)
        .await?;

    let public_owner = Actor::generate();
    let (mut public, _, publisher, mut chain) = probe.open(&public_owner, &[]).await?;
    let any = publisher.grant_any_read(&mut chain)?;
    probe
        .client(&public_owner, &public, chain.device_id)
        .append(std::slice::from_ref(&any))
        .await?;
    note(&mut public.grants, &any);
    let anyone = Caller {
        name: "any_read",
        actor: Actor::generate(),
        grant: None,
    };
    probe
        .try_all(&public, &anyone, &mut cases, &mut stored)
        .await?;

    eprintln!("admission: {} cases answered as admit says", cases.len());
    Ok(json!({
        "cases": cases,
        "blobs": stored.0,
        "bytes": stored.1,
    }))
}

/// Fold a grant entry the owner signed into the grants `admit` is asked with.
fn note(grants: &mut GrantState, entry: &SignedEntry) {
    if let SignedEntry::Grant { body, .. } = entry {
        grants.apply_grant(body);
    }
}

impl Probe<'_> {
    fn client(&self, actor: &Actor, database: &Database, device: DeviceId) -> RelayClient {
        RelayClient::new(
            self.relay_url,
            self.http,
            actor,
            database.database_id,
            device,
        )
    }

    /// Mint a database for `owner` and store its birth and one grant per member that has a role.
    async fn open(
        &self,
        owner: &Actor,
        members: &[(&'static str, Option<Role>)],
    ) -> Result<(Database, Vec<Caller>, Publisher, Chain), String> {
        let birth = self.ledger.mint(owner);
        let publisher = Publisher {
            actor: owner.clone(),
            database_id: birth.database_id,
        };
        let mut chain = Chain::new(new_device_id());
        let mut entries = vec![publisher.birth(&mut chain, &birth)?];
        let mut grants = GrantState::empty();
        let mut callers = Vec::new();
        let end = now_ms() + 3_600_000;
        for &(name, role) in members {
            let actor = Actor::generate();
            let grant = match role {
                Some(role) => {
                    let grant = publisher.grant_until(&mut chain, actor.node_key, role, end)?;
                    note(&mut grants, &grant);
                    entries.push(grant.clone());
                    Some(grant)
                }
                None => None,
            };
            callers.push(Caller { name, actor, grant });
        }
        let database = Database {
            database_id: birth.database_id,
            owner: owner.node_key,
            root_device: chain.device_id,
            grants,
        };
        self.client(owner, &database, chain.device_id)
            .append(&entries)
            .await?;
        Ok((database, callers, publisher, chain))
    }

    /// Every operation as `caller`, each compared with what `admit` says at that moment.
    async fn try_all(
        &self,
        database: &Database,
        caller: &Caller,
        cases: &mut Vec<Value>,
        stored: &mut (u64, u64),
    ) -> Result<(), String> {
        for tried in TRIED {
            let device = new_device_id();
            let client = self.client(&caller.actor, database, device);
            let entry = match tried {
                Tried::Proposal => Some(data(database, caller, device, StreamKind::Proposal)?),
                Tried::Direct => Some(data(database, caller, device, StreamKind::Direct)?),
                _ => None,
            };
            let operation = match (tried, &entry) {
                (Tried::Proposal | Tried::Direct, Some(entry)) => Operation::Deposit(entry),
                (Tried::BlobPut, _) => Operation::BlobPut,
                (Tried::Trim, _) => Operation::Trim,
                (Tried::BlobDrop, _) => Operation::BlobDrop,
                _ => Operation::Read,
            };
            let admitted = admit(
                &caller.actor.node_key,
                Some(&database.owner),
                &database.grants,
                now_ms(),
                operation,
            )
            .is_ok();
            let answer = self
                .call(database, &client, tried, entry.as_ref(), stored)
                .await;
            let status = match &answer {
                Ok(()) => 200,
                Err(error) => http_status(error).unwrap_or(0),
            };
            let agrees = if admitted {
                answer.is_ok() || (!tried.succeeds() && matches!(status, 400 | 404 | 409))
            } else {
                status == 403
            };
            eprintln!(
                "admission: {} {}: admit says {}, the relay answered HTTP {status}",
                caller.name,
                tried.name(),
                if admitted { "yes" } else { "no" },
            );
            if !agrees {
                return Err(format!(
                    "admission: {} {}: admit says {}, the relay answered {}",
                    caller.name,
                    tried.name(),
                    if admitted { "yes" } else { "no" },
                    answer.err().unwrap_or_else(|| "HTTP 200".into()),
                ));
            }
            cases.push(json!({
                "caller": caller.name,
                "operation": tried.name(),
                "admitted": admitted,
                "http_status": status,
            }));
        }
        Ok(())
    }

    async fn call(
        &self,
        database: &Database,
        client: &RelayClient,
        tried: Tried,
        entry: Option<&SignedEntry>,
        stored: &mut (u64, u64),
    ) -> Result<(), String> {
        let root = database.root_device.to_hex();
        match tried {
            Tried::Read => client
                .read(&database.owner.to_hex(), &root, 1)
                .await
                .map(|_| ()),
            Tried::Proposal | Tried::Direct => {
                let entry = entry.ok_or("admission: no entry to deposit")?;
                client.append(std::slice::from_ref(entry)).await
            }
            Tried::BlobPut => {
                let bytes = Bytes::copy_from_slice(&random_32());
                let digest: [u8; 32] = Sha256::digest(&bytes).into();
                let sha256 = Hex32::from_bytes(digest).to_hex();
                client.blob_put(&sha256, bytes).await?;
                self.ledger.blob(&client.database_hex, &sha256, BLOB_BYTES);
                stored.0 += 1;
                stored.1 += BLOB_BYTES;
                Ok(())
            }
            Tried::Trim => client.trim(&root, 1).await.map(|_| ()),
            Tried::BlobDrop => {
                let request = BlobDropRequest {
                    database_id: client.database_hex.clone(),
                    snapshot: StreamPosition {
                        writer_key: None,
                        device_id: root,
                        writer_seq: 1,
                    },
                    heads: Vec::new(),
                    sha256: vec![Hex32::from_bytes(random_32()).to_hex()],
                };
                client.call::<BlobDrop>(&request).await.map(|_| ())
            }
        }
    }
}

/// The first data entry of a fresh stream of `caller` on `stream`, citing the caller's grant
/// when it has one.
fn data(
    database: &Database,
    caller: &Caller,
    device: DeviceId,
    stream: StreamKind,
) -> Result<SignedEntry, String> {
    let (seen_heads, seen_lamports) = match &caller.grant {
        Some(grant) => (
            vec![entry_hash(grant).map_err(|e| e.to_string())?],
            vec![grant.header().lamport],
        ),
        None => (Vec::new(), Vec::new()),
    };
    let ctx = AuthorCtx {
        database_id: database.database_id,
        node_key: caller.actor.node_key,
        device_id: device,
        stream_head: None,
        seen_heads,
        seen_lamports,
        authored_at_ms: now_ms(),
    };
    let body = data_record(stream, "relay_probe_admission", caller.name, b"admission");
    author_data(&ctx, &caller.actor.signing_key, body).map_err(|e| e.to_string())
}

//! Grants against the relay, with entries a real node never sends.
//!
//! A `write` member whose grant has an end deposits a direct entry. The relay refuses a proposal
//! from a `read` member, and a bundle entry and a `blob.put` from a `submit` member. Once the
//! grant's end has passed the relay refuses the member's next `log.append` and `blob.put` with
//! HTTP 403.
//! Grants only add and there is no revoke; access ends only when `until_ms` passes. A node key
//! that was never granted gets 403 on `log.append` and on `log.read`.
//!
//! The relay also checks the publisher's grants: a grant whose signature does not verify and a
//! grant with no `until_ms` are refused with HTTP 400, and a grant that names `renew_until_ms` is
//! stored and gives its member the database.
//!
//! Which entries count is the node's rule, and real nodes prove it
//! (`scripts/operations/shared_database_proof.py`). This file holds no copy of that rule.

use bytes::Bytes;
use mutation_log::{
    author_bundle, author_data, data_record, entry_hash, verify_entry_signature, AuthorCtx,
    BundleBody, DatabaseId, DeviceId, Grantee, Hex32, NodeKey, Role, SignedEntry, StreamKind,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::chain::{Chain, Publisher};
use crate::identity::{new_device_id, now_ms, Actor};
use crate::relay::RelayClient;

/// Namespace of the records the members propose.
const MEMBER_NAMESPACE: &str = "relay_probe_member";
/// Record key of the member's stored proposal.
const MEMBER_KEY: &str = "from-member";
/// How long past a grant's end the probe waits before it expects a refusal, for
/// the difference between this runner's clock and the relay's.
pub const CLOCK_MARGIN_MS: u64 = 5_000;

/// Where the database lives: relay, owner and the publisher's first device stream.
pub struct Scene<'a> {
    pub http: &'a reqwest::Client,
    pub relay_url: &'a str,
    pub database_id: DatabaseId,
    pub owner: NodeKey,
    pub root_device: DeviceId,
}

impl Scene<'_> {
    fn client(&self, actor: &Actor, device: DeviceId) -> RelayClient {
        RelayClient::new(self.relay_url, self.http, actor, self.database_id, device)
    }
}

/// A node holding a publisher `write` grant, signing through its own device stream.
pub struct Member {
    actor: Actor,
    chain: Chain,
    grant: SignedEntry,
}

impl Member {
    /// Author a data entry on `stream` that cites the member's grant. It does
    /// not move the chain: the caller advances it when the entry is stored.
    fn author(
        &self,
        database_id: DatabaseId,
        stream: StreamKind,
        record_key: &str,
        text: &str,
    ) -> Result<SignedEntry, String> {
        let grant = self.grant.header();
        let grant_hash = entry_hash(&self.grant).map_err(|e| e.to_string())?;
        let ctx = AuthorCtx {
            database_id,
            node_key: self.actor.node_key,
            device_id: self.chain.device_id,
            stream_head: self.chain.head(),
            seen_heads: vec![grant_hash],
            seen_lamports: vec![grant.lamport],
            authored_at_ms: now_ms(),
        };
        let body = data_record(stream, MEMBER_NAMESPACE, record_key, text.as_bytes());
        author_data(&ctx, &self.actor.signing_key, body).map_err(|e| e.to_string())
    }
}

/// The member reads the publisher's root stream, checks every signature, finds its own `write`
/// grant, and appends one direct entry. The relay refuses a proposal from a `read` member, and a
/// bundle entry and a blob from a `submit` member.
pub async fn propose_as_member(
    scene: &Scene<'_>,
    actor: Actor,
    submit: &Actor,
    reader: &Actor,
) -> Result<Member, String> {
    let device = new_device_id();
    let client = scene.client(&actor, device);
    let entries = client
        .read(&scene.owner.to_hex(), &scene.root_device.to_hex(), 1)
        .await?;
    for entry in &entries {
        verify_entry_signature(entry).map_err(|e| {
            format!("the relay returned a publisher entry that does not verify: {e}")
        })?;
    }
    let grant = entries
        .into_iter()
        .find(|entry| names_member(entry, actor.node_key))
        .ok_or("the publisher stream has no write grant for the member")?;
    let mut member = Member {
        actor,
        chain: Chain::new(device),
        grant,
    };
    let reader_device = new_device_id();
    let by_reader = plain_data(
        reader,
        &Chain::new(reader_device),
        scene.database_id,
        StreamKind::Proposal,
    )?;
    refused(
        "read member",
        "log.append of a proposal",
        403,
        scene
            .client(reader, reader_device)
            .append(std::slice::from_ref(&by_reader))
            .await,
    )?;
    submit_refusals(scene, submit).await?;
    let first = member.author(
        scene.database_id,
        StreamKind::Direct,
        MEMBER_KEY,
        "written by a write member",
    )?;
    client.append(std::slice::from_ref(&first)).await?;
    member.chain.advance(&first)?;
    Ok(member)
}

/// A `submit` member is refused a bundle entry and a blob.
async fn submit_refusals(scene: &Scene<'_>, submit: &Actor) -> Result<(), String> {
    let device = new_device_id();
    let client = scene.client(submit, device);
    let ctx = AuthorCtx {
        database_id: scene.database_id,
        node_key: submit.node_key,
        device_id: device,
        stream_head: None,
        seen_heads: Vec::new(),
        seen_lamports: Vec::new(),
        authored_at_ms: now_ms(),
    };
    let blob: [u8; 32] = Sha256::digest(b"bundle from a submit member").into();
    let body = BundleBody {
        blob_sha256: Hex32::from_bytes(blob),
        blob_size: 1,
        change_count: 1,
        grant_at_device: None,
        grant_at_seq: None,
    };
    let bundle = author_bundle(&ctx, &submit.signing_key, body).map_err(|e| e.to_string())?;
    refused(
        "submit member",
        "log.append of a bundle entry",
        403,
        client.append(std::slice::from_ref(&bundle)).await,
    )?;
    let probe = Bytes::from_static(b"blob from a submit member");
    let digest: [u8; 32] = Sha256::digest(&probe).into();
    refused(
        "submit member",
        "blob.put",
        403,
        client
            .blob_put(&Hex32::from_bytes(digest).to_hex(), probe)
            .await,
    )
}

/// A data entry on `stream` at the head of `chain`, signed by `actor`, citing nothing.
fn plain_data(
    actor: &Actor,
    chain: &Chain,
    database_id: DatabaseId,
    stream: StreamKind,
) -> Result<SignedEntry, String> {
    let ctx = AuthorCtx {
        database_id,
        node_key: actor.node_key,
        device_id: chain.device_id,
        stream_head: chain.head(),
        seen_heads: Vec::new(),
        seen_lamports: Vec::new(),
        authored_at_ms: now_ms(),
    };
    let body = data_record(stream, MEMBER_NAMESPACE, MEMBER_KEY, b"not granted");
    author_data(&ctx, &actor.signing_key, body).map_err(|e| e.to_string())
}

fn names_member(entry: &SignedEntry, member: NodeKey) -> bool {
    matches!(
        entry,
        SignedEntry::Grant { body, .. }
            if body.grantee == Grantee::Member(member) && body.role == Role::Write
    )
}

/// Once the member's grant has ended by the relay's clock, a new proposal
/// `log.append` and `blob.put` by the member must get 403. `until_ms` is the
/// grant's end; the wait adds a margin for the clock difference with the relay.
pub async fn expect_ended(scene: &Scene<'_>, member: &Member, until_ms: u64) -> Result<(), String> {
    let wait = until_ms.saturating_sub(now_ms()) + CLOCK_MARGIN_MS;
    tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
    let client = scene.client(&member.actor, member.chain.device_id);
    let late = member.author(
        scene.database_id,
        StreamKind::Direct,
        "late",
        "written after the grant ended",
    )?;
    refused(
        "member whose grant ended",
        "log.append",
        403,
        client.append(std::slice::from_ref(&late)).await,
    )?;
    let probe = Bytes::from_static(b"blob from a member whose grant ended");
    let digest: [u8; 32] = Sha256::digest(&probe).into();
    refused(
        "member whose grant ended",
        "blob.put",
        403,
        client
            .blob_put(&Hex32::from_bytes(digest).to_hex(), probe)
            .await,
    )
}

/// A real node key that was never granted must get 403 on a signed append of a proposal and of a
/// direct entry, and on a read of this non-public database. Returns `403` when all are refused.
pub async fn expect_nongrantee(scene: &Scene<'_>) -> Result<u16, String> {
    let stranger = Actor::generate();
    let device = new_device_id();
    let client = scene.client(&stranger, device);
    let chain = Chain::new(device);
    for stream in [StreamKind::Proposal, StreamKind::Direct] {
        let entry = plain_data(&stranger, &chain, scene.database_id, stream)?;
        refused(
            "nongrantee",
            "log.append",
            403,
            client.append(std::slice::from_ref(&entry)).await,
        )?;
    }
    refused(
        "nongrantee",
        "log.read",
        403,
        client
            .read(&scene.owner.to_hex(), &scene.root_device.to_hex(), 1)
            .await
            .map(|_| ()),
    )?;
    Ok(403)
}

/// What the relay checks of a publisher grant. `chain` is the publisher's stream; it moves only
/// for the grant the relay stores.
///
/// 1. A grant whose signature was changed after signing is refused with HTTP 400.
/// 2. A grant with no `until_ms` is refused with HTTP 400.
/// 3. A grant that names `renew_until_ms` is stored, and its member then reads the stream.
pub async fn expect_grant_rules(
    scene: &Scene<'_>,
    publisher: &Publisher,
    chain: &mut Chain,
) -> Result<(), String> {
    let client = scene.client(&publisher.actor, chain.device_id);
    let end = now_ms() + 3_600_000;

    let mut tampered = publisher.grant_until(
        &mut chain.clone(),
        Actor::generate().node_key,
        Role::Read,
        end,
    )?;
    tamper_signature(&mut tampered);
    refused(
        "publisher",
        "log.append of a grant with a changed signature",
        400,
        client.append(std::slice::from_ref(&tampered)).await,
    )?;

    let whole = publisher.grant_until(
        &mut chain.clone(),
        Actor::generate().node_key,
        Role::Read,
        end,
    )?;
    let mut endless = serde_json::to_value(&whole).map_err(|e| format!("encode grant: {e}"))?;
    if !remove_key(&mut endless, "until_ms") {
        return Err("the grant JSON has no until_ms to leave out".into());
    }
    refused(
        "publisher",
        "log.append of a grant with no until_ms",
        400,
        client.append_values(std::slice::from_ref(&endless)).await,
    )?;

    let renewed = Actor::generate();
    let grant = publisher.grant_renewing(chain, renewed.node_key, Role::Read, end, end + 60_000)?;
    client
        .append(std::slice::from_ref(&grant))
        .await
        .map_err(|e| format!("a grant with renew_until_ms was not stored: {e}"))?;
    let read = scene
        .client(&renewed, new_device_id())
        .read(&scene.owner.to_hex(), &scene.root_device.to_hex(), 1)
        .await
        .map_err(|e| format!("the member of a grant with renew_until_ms cannot read: {e}"))?;
    if !read.contains(&grant) {
        return Err(
            "the relay did not return the grant with renew_until_ms as it was signed".into(),
        );
    }
    Ok(())
}

/// Change the first character of the signature, so the entry no longer verifies.
pub fn tamper_signature(entry: &mut SignedEntry) {
    let signature = &mut entry.header_mut().signature;
    let flipped = if signature.starts_with('A') { "B" } else { "A" };
    signature.replace_range(..1, flipped);
}

/// Remove `key` from `value` wherever it is; whether it was there.
fn remove_key(value: &mut Value, key: &str) -> bool {
    let mut found = false;
    match value {
        Value::Object(map) => {
            found = map.remove(key).is_some();
            for inner in map.values_mut() {
                found |= remove_key(inner, key);
            }
        }
        Value::Array(items) => {
            for inner in items {
                found |= remove_key(inner, key);
            }
        }
        _ => {}
    }
    found
}

fn refused(who: &str, call: &str, status: u16, outcome: Result<(), String>) -> Result<(), String> {
    match outcome {
        Ok(()) => Err(format!("relay accepted {call} from a {who}")),
        Err(error) if http_status(&error) == Some(status) => Ok(()),
        Err(error) => Err(format!(
            "{who} {call} failed with something other than {status}: {error}"
        )),
    }
}

pub(crate) fn http_status(error: &str) -> Option<u16> {
    let rest = error.split("HTTP ").nth(1)?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

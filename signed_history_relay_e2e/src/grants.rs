//! Grants against the relay: a `write` member whose grant has an end proposes,
//! the publisher incorporates the proposal, the grant's end passes, and the relay
//! refuses the member's next `log.append` and `blob.put` with HTTP 403. Grants
//! only add and there is no revoke; access ends only when `until_ms` passes. It
//! refuses a data entry from a `read` member, and a bundle entry and a
//! `blob.put` from a `submit` member. Only the publisher signs entries that
//! count: the member's proposal stays stored and the publisher's incorporation
//! is what puts its record in the history. A never-granted node key gets 403 on
//! signed `log.append` and on `log.read` of a non-public database.

use bytes::Bytes;
use mutation_log::{
    author_bundle, author_data, data_record, entry_hash, AcceptOutcome, AuthorCtx, BundleBody,
    DatabaseId, DeviceId, Grantee, Hex32, NodeKey, Role, SignedEntry, StreamKind, VerifiedHistory,
};
use sha2::{Digest, Sha256};
use signed_history_materialize::encode_string_field;

use crate::chain::Chain;
use crate::identity::{new_device_id, now_ms, Actor};
use crate::relay::RelayClient;

/// FoldDB schema (history namespace) for records proposed by the member.
pub const MEMBER_NAMESPACE: &str = "relay_e2e_member";
/// Record key of the member's one incorporated proposal.
pub const MEMBER_KEY: &str = "from-member";
/// How long past a grant's end the proof waits before it expects a refusal, for
/// the difference between this runner's clock and the relay's.
pub const CLOCK_MARGIN_MS: u64 = 5_000;
/// Text of the member's incorporated proposal.
pub const MEMBER_TEXT: &str = "proposed by a write member and incorporated by the publisher";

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
    proposal: Option<SignedEntry>,
}

impl Member {
    pub const fn node_key(&self) -> NodeKey {
        self.actor.node_key
    }

    /// The proposal the member deposited; the publisher incorporates it.
    pub fn proposal(&self) -> Result<&SignedEntry, String> {
        self.proposal
            .as_ref()
            .ok_or_else(|| "member has not proposed yet".to_owned())
    }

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
        let value = encode_string_field(text);
        let body = data_record(stream, MEMBER_NAMESPACE, record_key, &value);
        author_data(&ctx, &self.actor.signing_key, body).map_err(|e| e.to_string())
    }
}

/// The member reads the publisher's root stream, verifies it with AcceptEntry,
/// finds its own `write` grant, and appends one proposal. The relay refuses a
/// data entry from a `read` member, and a bundle entry and a blob from a
/// `submit` member.
pub async fn propose_as_member(
    scene: &Scene<'_>,
    actor: Actor,
    submit: &Actor,
    reader: &Actor,
) -> Result<Member, String> {
    let device = new_device_id();
    let client = scene.client(&actor, device);
    let page = client
        .read(&scene.owner.to_hex(), &scene.root_device.to_hex(), 1)
        .await?;
    let mut view = VerifiedHistory::new(scene.database_id);
    for entry in &page.entries {
        if let AcceptOutcome::Reject { reason } = view.accept_entry(entry.clone()) {
            return Err(format!("member rejected a publisher entry: {reason:?}"));
        }
    }
    if view.grants().role_of(&actor.node_key) != Some(Role::Write) {
        return Err("member holds no write grant in the publisher history".into());
    }
    let grant = page
        .entries
        .into_iter()
        .find(|entry| names_member(entry, actor.node_key))
        .ok_or("publisher history has no grant entry for the member")?;
    let mut member = Member {
        actor,
        chain: Chain::new(device),
        grant,
        proposal: None,
    };
    let reader_device = new_device_id();
    let by_reader = member_data(reader, &Chain::new(reader_device), scene.database_id)?;
    refused(
        "read member",
        "log.append of a proposal",
        scene
            .client(reader, reader_device)
            .append(std::slice::from_ref(&by_reader))
            .await,
    )?;
    submit_refusals(scene, submit).await?;
    let first = member.author(
        scene.database_id,
        StreamKind::Proposal,
        MEMBER_KEY,
        MEMBER_TEXT,
    )?;
    client.append(std::slice::from_ref(&first)).await?;
    member.chain.advance(&first)?;
    member.proposal = Some(first);
    Ok(member)
}

/// A `submit` member is refused a bundle entry and a blob.
async fn submit_refusals(scene: &Scene<'_>, submit: &Actor) -> Result<(), String> {
    let device = new_device_id();
    let client = scene.client(submit, device);
    let chain = Chain::new(device);
    let ctx = AuthorCtx {
        database_id: scene.database_id,
        node_key: submit.node_key,
        device_id: device,
        stream_head: chain.head(),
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
        client.append(std::slice::from_ref(&bundle)).await,
    )?;
    let probe = Bytes::from_static(b"blob from a submit member");
    let digest: [u8; 32] = Sha256::digest(&probe).into();
    refused(
        "submit member",
        "blob.put",
        client
            .blob_put(&Hex32::from_bytes(digest).to_hex(), probe)
            .await,
    )
}

/// A proposal that writes the member's record, from a member that may not propose.
fn member_data(
    actor: &Actor,
    chain: &Chain,
    database_id: DatabaseId,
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
    let value = encode_string_field(MEMBER_TEXT);
    let body = data_record(StreamKind::Proposal, MEMBER_NAMESPACE, MEMBER_KEY, &value);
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
        StreamKind::Proposal,
        "late",
        "proposed after the grant ended",
    )?;
    refused(
        "member whose grant ended",
        "log.append",
        client.append(std::slice::from_ref(&late)).await,
    )?;
    let probe = Bytes::from_static(b"blob from a member whose grant ended");
    let digest: [u8; 32] = Sha256::digest(&probe).into();
    refused(
        "member whose grant ended",
        "blob.put",
        client
            .blob_put(&Hex32::from_bytes(digest).to_hex(), probe)
            .await,
    )
}

/// A real node key that was never granted must get 403 on signed append and on
/// read of this non-public database. Returns `403` when both calls are refused.
pub async fn expect_nongrantee(scene: &Scene<'_>) -> Result<u16, String> {
    let stranger = Actor::generate();
    let device = new_device_id();
    let client = scene.client(&stranger, device);
    let mut chain = Chain::new(device);
    let probe = stranger_append(&stranger, &mut chain, scene.database_id)?;
    refused(
        "nongrantee",
        "log.append",
        client.append(std::slice::from_ref(&probe)).await,
    )?;
    refused(
        "nongrantee",
        "log.read",
        client
            .read(&scene.owner.to_hex(), &scene.root_device.to_hex(), 1)
            .await
            .map(|_| ()),
    )?;
    Ok(403)
}

fn stranger_append(
    actor: &Actor,
    chain: &mut Chain,
    database_id: DatabaseId,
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
    let value = encode_string_field("nongrantee probe");
    let body = data_record(StreamKind::Direct, "relay_e2e_nongrantee", "probe", &value);
    let entry = author_data(&ctx, &actor.signing_key, body).map_err(|e| e.to_string())?;
    chain.advance(&entry)?;
    Ok(entry)
}

fn refused(who: &str, call: &str, outcome: Result<(), String>) -> Result<(), String> {
    match outcome {
        Ok(()) => Err(format!("relay accepted {call} from a {who}")),
        Err(error) if http_status(&error) == Some(403) => Ok(()),
        Err(error) => Err(format!(
            "{who} {call} failed with something other than 403: {error}"
        )),
    }
}

pub(crate) fn http_status(error: &str) -> Option<u16> {
    let rest = error.split("HTTP ").nth(1)?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

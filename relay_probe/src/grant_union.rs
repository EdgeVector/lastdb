//! Grants add up, end and are renewed; `submit` deposits proposals and `write` deposits direct.
//!
//! One database, two members. `short` holds one `submit` grant with a short end. `unioned` holds
//! three grants: `read` with a long end, `write` with the short end, and a later `read` with an
//! earlier end. A member's access at a moment is the union of its grants in force then, so:
//!
//! - before the short end `short` reads and proposes, `unioned` reads, writes direct, and puts a
//!   blob;
//! - after it `short` is refused everything, and `unioned` still reads (its long `read` grant;
//!   the later grant with an earlier end shortens nothing) but no longer writes or puts a blob;
//! - a new `submit` grant with a later end (a renewal, with `renew_until_ms`) gives `short` back
//!   its read and its next proposal, on the same stream with no gap.
//!
//! For every one of those calls the step asks `mutation_log::admit` with the grants it signed
//! and makes the call: the relay must answer HTTP 403 exactly where `admit` refuses. The step
//! also says what each answer must be, so a change of the rule itself fails here.
//!
//! Also here, because a node never sends them: the same batch of grants appended twice is
//! stored once; a `write` member's direct entries on two devices come back from one read by writer;
//! a member's `schema` and `bundle` entries are refused (HTTP 403); and an entry of a retired
//! kind (`lease`) or a grant with a retired role (`revoked`) is refused as not an entry at all
//! (HTTP 400), from the owner and from a member.

use bytes::Bytes;
use mutation_log::{
    admit, author_data, data_record, entry_hash, AuthorCtx, DatabaseId, DeviceId, GrantState,
    Hex32, NodeKey, Operation, Role, SignedEntry, StreamKind,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::chain::{Chain, Publisher};
use crate::grants::{http_status, CLOCK_MARGIN_MS};
use crate::identity::{new_device_id, now_ms, random_32, Actor};
use crate::ledger::Ledger;
use crate::relay::RelayClient;

mod refused;

/// How long the short grants last: long enough for every call that must come before their end.
const SHORT_GRANT_MS: u64 = 40_000;
/// The end of the grants that outlast the run.
const LONG_GRANT_MS: u64 = 3_600_000;
/// The length of the blob an admitted `blob.put` stores: one `random_32`.
const BLOB_BYTES: usize = 32;
/// Namespace of the records the members propose.
const NAMESPACE: &str = "relay_probe_grant_union";

/// What a member tries.
#[derive(Clone, Copy)]
enum Tried {
    Read,
    Proposal,
    Direct,
    BlobPut,
}

impl Tried {
    const fn name(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Proposal => "deposit_proposal",
            Self::Direct => "deposit_direct",
            Self::BlobPut => "blob_put",
        }
    }
}

/// The database of the step and the grants its owner signed so far.
struct Stage<'a> {
    http: &'a reqwest::Client,
    relay_url: &'a str,
    ledger: &'a Ledger,
    database_id: DatabaseId,
    owner: NodeKey,
    root_device: DeviceId,
    grants: GrantState,
    cases: Vec<Value>,
}

/// A member, its device stream, and the grant its proposals cite.
struct Member {
    name: &'static str,
    actor: Actor,
    chain: Chain,
    grant: SignedEntry,
}

impl Member {
    fn new(name: &'static str, actor: Actor, grant: SignedEntry) -> Self {
        Self {
            name,
            actor,
            chain: Chain::new(new_device_id()),
            grant,
        }
    }

    /// The author context of the member's next entry on `chain`, citing its grant.
    fn ctx(&self, database_id: DatabaseId, chain: &Chain) -> Result<AuthorCtx, String> {
        Ok(AuthorCtx {
            database_id,
            node_key: self.actor.node_key,
            device_id: chain.device_id,
            stream_head: chain.head(),
            seen_heads: vec![entry_hash(&self.grant).map_err(|e| e.to_string())?],
            seen_lamports: vec![self.grant.header().lamport],
            authored_at_ms: now_ms(),
        })
    }

    /// The member's next data entry on `chain`. It does not move the chain.
    fn data(
        &self,
        database_id: DatabaseId,
        chain: &Chain,
        stream: StreamKind,
        key: &str,
        plain: &[u8],
    ) -> Result<SignedEntry, String> {
        let body = data_record(stream, NAMESPACE, key, plain);
        author_data(
            &self.ctx(database_id, chain)?,
            &self.actor.signing_key,
            body,
        )
        .map_err(|e| e.to_string())
    }

    fn proposal(
        &self,
        database_id: DatabaseId,
        chain: &Chain,
        key: &str,
    ) -> Result<SignedEntry, String> {
        self.data(database_id, chain, StreamKind::Proposal, key, b"proposed")
    }

    fn direct(
        &self,
        database_id: DatabaseId,
        chain: &Chain,
        key: &str,
    ) -> Result<SignedEntry, String> {
        self.data(database_id, chain, StreamKind::Direct, key, b"written")
    }
}

/// Run the step. The report has every case with what `admit` said and what the relay answered.
pub async fn prove(
    http: &reqwest::Client,
    relay_url: &str,
    ledger: &Ledger,
) -> Result<Value, String> {
    let owner = Actor::generate();
    let birth = ledger.mint(&owner);
    let publisher = Publisher {
        actor: owner.clone(),
        database_id: birth.database_id,
    };
    let mut chain = Chain::new(new_device_id());
    let born = publisher.birth(&mut chain, &birth)?;
    let mut stage = Stage {
        http,
        relay_url,
        ledger,
        database_id: birth.database_id,
        owner: owner.node_key,
        root_device: chain.device_id,
        grants: GrantState::empty(),
        cases: Vec::new(),
    };
    let root = stage.client(&owner, chain.device_id);
    root.append(std::slice::from_ref(&born)).await?;
    refused::retired_from_owner(&root, &publisher, &chain).await?;

    let short_end = now_ms() + SHORT_GRANT_MS;
    let long_end = now_ms() + LONG_GRANT_MS;
    let (short, unioned) = (Actor::generate(), Actor::generate());
    let submit = publisher.grant_until(&mut chain, short.node_key, Role::Submit, short_end)?;
    let write = publisher.grant_until(&mut chain, unioned.node_key, Role::Write, short_end)?;
    let batch = vec![
        submit.clone(),
        publisher.grant_until(&mut chain, unioned.node_key, Role::Read, long_end)?,
        write.clone(),
        publisher.grant_until(&mut chain, unioned.node_key, Role::Read, now_ms() + 5_000)?,
    ];
    root.append(&batch).await?;
    root.append(&batch)
        .await
        .map_err(|e| format!("grant union: the same batch of grants a second time: {e}"))?;
    for grant in &batch {
        stage.note(grant);
    }
    let mut short = Member::new("short_submit", short, submit);
    let mut unioned = Member::new("unioned", unioned, write);

    let two_devices = stage.before_end(&root, &mut short, &mut unioned).await?;

    let wait = short_end.saturating_sub(now_ms()) + CLOCK_MARGIN_MS;
    tokio::time::sleep(std::time::Duration::from_millis(wait)).await;
    stage.after_end(&mut short, &mut unioned).await?;

    let renewed = publisher.grant_renewing(
        &mut chain,
        short.actor.node_key,
        Role::Submit,
        now_ms() + LONG_GRANT_MS,
        now_ms() + LONG_GRANT_MS + 60_000,
    )?;
    root.append(std::slice::from_ref(&renewed)).await?;
    stage.note(&renewed);
    short.grant = renewed;
    for tried in [Tried::Read, Tried::Proposal] {
        stage.check("renewed", &mut short, tried, true).await?;
    }
    let stream_seq = short.chain.head().map_or(0, |head| head.writer_seq);
    if stream_seq != 2 {
        return Err(format!(
            "grant union: the renewed member's stream is at {stream_seq}, not 2"
        ));
    }

    eprintln!(
        "grant union: {} cases answered as admit says",
        stage.cases.len()
    );
    let blobs = stage
        .cases
        .iter()
        .filter(|case| case["operation"] == "blob_put" && case["admitted"] == true)
        .count();
    Ok(json!({
        "cases": stage.cases,
        "blobs": blobs,
        "bytes": blobs * BLOB_BYTES,
        "duplicate_batch_stored_once": true,
        "two_device_entries": two_devices,
        "member_schema_refused": true,
        "member_bundle_refused": true,
        "retired_kinds_refused": true,
        "renewed_stream_seq": stream_seq,
    }))
}

impl Stage<'_> {
    fn client(&self, actor: &Actor, device: DeviceId) -> RelayClient {
        RelayClient::new(self.relay_url, self.http, actor, self.database_id, device)
    }

    /// Add a grant entry the owner signed to the grants `admit` is asked with.
    fn note(&mut self, entry: &SignedEntry) {
        if let SignedEntry::Grant { body, .. } = entry {
            self.grants.apply_grant(body);
        }
    }

    /// Before the short end `short` proposes, `unioned` writes direct and puts a blob. Returns
    /// how many entries of `unioned` the owner read from its two devices.
    async fn before_end(
        &mut self,
        root: &RelayClient,
        short: &mut Member,
        unioned: &mut Member,
    ) -> Result<usize, String> {
        for tried in [Tried::Read, Tried::Proposal] {
            self.check("before_end", short, tried, true).await?;
        }
        for tried in [Tried::Read, Tried::Direct, Tried::BlobPut] {
            self.check("before_end", unioned, tried, true).await?;
        }
        let two_devices = self.second_device(root, unioned).await?;
        self.member_entries_refused(unioned).await?;
        Ok(two_devices)
    }

    /// After the short end: `short` holds nothing, and `unioned` holds its long `read` grant.
    async fn after_end(&mut self, short: &mut Member, unioned: &mut Member) -> Result<(), String> {
        for tried in [Tried::Read, Tried::Proposal, Tried::BlobPut] {
            self.check("after_end", short, tried, false).await?;
        }
        self.check("after_end", unioned, Tried::Read, true).await?;
        for tried in [Tried::Direct, Tried::BlobPut] {
            self.check("after_end", unioned, tried, false).await?;
        }
        Ok(())
    }

    /// One call as `member`. `admit` must say `expect`, and the relay must answer as `admit`
    /// says. A stored data entry moves the member's chain.
    async fn check(
        &mut self,
        when: &'static str,
        member: &mut Member,
        tried: Tried,
        expect: bool,
    ) -> Result<(), String> {
        let client = self.client(&member.actor, member.chain.device_id);
        let entry = match tried {
            Tried::Proposal => Some(member.proposal(self.database_id, &member.chain, when)?),
            Tried::Direct => Some(member.direct(self.database_id, &member.chain, when)?),
            _ => None,
        };
        let operation = match (tried, &entry) {
            (Tried::Proposal | Tried::Direct, Some(entry)) => Operation::Deposit(entry),
            (Tried::BlobPut, _) => Operation::BlobPut,
            _ => Operation::Read,
        };
        let admitted = admit(
            &member.actor.node_key,
            Some(&self.owner),
            &self.grants,
            now_ms(),
            operation,
        )
        .is_ok();
        let what = format!("grant union: {when}: {} {}", member.name, tried.name());
        if admitted != expect {
            return Err(format!(
                "{what}: admit says {admitted}, and the union of the grants gives {expect}"
            ));
        }
        let answer = match (tried, &entry) {
            (Tried::Proposal | Tried::Direct, Some(entry)) => {
                client.append(std::slice::from_ref(entry)).await
            }
            (Tried::BlobPut, _) => self.blob_put(&client).await,
            _ => client
                .read(&self.owner.to_hex(), &self.root_device.to_hex(), 1)
                .await
                .map(|_| ()),
        };
        let status = match &answer {
            Ok(()) => 200,
            Err(error) => http_status(error).unwrap_or(0),
        };
        eprintln!("{what}: admit says {admitted}, the relay answered HTTP {status}");
        if admitted != answer.is_ok() || (!admitted && status != 403) {
            return Err(format!(
                "{what}: admit says {admitted}, the relay answered {}",
                answer.err().unwrap_or_else(|| "HTTP 200".into()),
            ));
        }
        if let Some(entry) = entry.as_ref().filter(|_| admitted) {
            member.chain.advance(entry)?;
        }
        self.cases.push(json!({
            "when": when,
            "caller": member.name,
            "operation": tried.name(),
            "admitted": admitted,
            "http_status": status,
        }));
        Ok(())
    }

    /// `blob.put` of 32 fresh bytes, recorded for the cleanup when the relay stored it.
    async fn blob_put(&self, client: &RelayClient) -> Result<(), String> {
        let bytes = Bytes::copy_from_slice(&random_32());
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        let sha256 = Hex32::from_bytes(digest).to_hex();
        client.blob_put(&sha256, bytes).await?;
        self.ledger.blob(&client.database_hex, &sha256, 32);
        Ok(())
    }
}

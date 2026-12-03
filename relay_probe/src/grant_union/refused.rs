//! What a relay refuses in the database of the grant union, and the read of a member's two
//! devices: a member's `schema` and `bundle` entries (HTTP 403, as `admit` says), and an entry of
//! a retired kind or a grant with a retired role (HTTP 400: neither is an entry).

use mutation_log::{
    admit, author_bundle, author_schema, data_record, BundleBody, Hex32, Operation, Role,
    SchemaBody, SignedEntry, StreamKind,
};
use relay_protocol::{LogRead, LogReadRequest, ReadItem};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{Member, Stage, LONG_GRANT_MS, NAMESPACE};
use crate::chain::{Chain, Publisher};
use crate::grants::http_status;
use crate::identity::{new_device_id, now_ms, Actor};
use crate::relay::RelayClient;

impl Stage<'_> {
    /// The write member publishes on a second device. One read by writer, with no device,
    /// returns the direct entries of both devices, and so do two pages of one entry. Returns how
    /// many entries of the member the owner read.
    pub(super) async fn second_device(
        &self,
        root: &RelayClient,
        member: &Member,
    ) -> Result<usize, String> {
        let chain = Chain::new(new_device_id());
        let entry = member.direct(self.database_id, &chain, "second_device")?;
        self.client(&member.actor, chain.device_id)
            .append(std::slice::from_ref(&entry))
            .await
            .map_err(|e| format!("grant union: a direct entry on a second device: {e}"))?;
        let read = root.read_writer(&member.actor.node_key.to_hex()).await?;
        let devices: std::collections::BTreeSet<String> = read
            .iter()
            .map(|entry| entry.header().device_id.to_hex())
            .collect();
        if devices.len() != 2 || !read.contains(&entry) {
            return Err(format!(
                "grant union: a read by writer returned {} entries of {} devices, not both devices' writes",
                read.len(),
                devices.len()
            ));
        }
        // Pages of one entry walk both devices: the cursor carries the device.
        let mut paged = std::collections::BTreeSet::new();
        let mut cursor = None;
        for page in 1..=2 {
            let answer = root
                .call::<LogRead>(&LogReadRequest {
                    database_id: root.database_hex.clone(),
                    writer_key: Some(member.actor.node_key.to_hex()),
                    cursor: cursor.take(),
                    limit: Some(1),
                    ..LogReadRequest::default()
                })
                .await?;
            let [ReadItem::Entry(entry)] = answer.entries.as_slice() else {
                return Err(format!(
                    "grant union: page {page} of a read by writer with limit 1 has {} items",
                    answer.entries.len()
                ));
            };
            paged.extend(entry["device_id"].as_str().map(str::to_owned));
            cursor = answer.cursor;
        }
        if paged != devices {
            return Err(
                "grant union: two pages of one entry did not walk both devices of the member"
                    .into(),
            );
        }
        Ok(read.len())
    }

    /// A `write` member's `schema` entry and `bundle` entry are refused with HTTP 403: `admit`
    /// refuses both. Its entry of a retired kind is refused with HTTP 400.
    pub(super) async fn member_entries_refused(&self, member: &Member) -> Result<(), String> {
        let chain = Chain::new(new_device_id());
        let ctx = member.ctx(self.database_id, &chain)?;
        let client = self.client(&member.actor, chain.device_id);
        let schema = SchemaBody {
            namespace: NAMESPACE.to_owned(),
            definition: b"{}".to_vec(),
        };
        let schema =
            author_schema(&ctx, &member.actor.signing_key, schema).map_err(|e| e.to_string())?;
        let digest: [u8; 32] = Sha256::digest(b"bundle from a write member").into();
        let bundle = BundleBody {
            blob_sha256: Hex32::from_bytes(digest),
            blob_size: 1,
            change_count: 1,
            grant_at_device: None,
            grant_at_seq: None,
        };
        let bundle =
            author_bundle(&ctx, &member.actor.signing_key, bundle).map_err(|e| e.to_string())?;
        for (name, entry) in [("schema", &schema), ("bundle", &bundle)] {
            let refused = admit(
                &member.actor.node_key,
                Some(&self.owner),
                &self.grants,
                now_ms(),
                Operation::Deposit(entry),
            )
            .is_err();
            if !refused {
                return Err(format!("grant union: admit admits a member's {name} entry"));
            }
            expect_status(
                &format!("a write member's {name} entry"),
                403,
                client.append(std::slice::from_ref(entry)).await,
            )?;
        }
        let proposal = member.proposal(self.database_id, &chain, "retired")?;
        expect_status(
            "a member's entry of the retired kind lease",
            400,
            client.append_values(&[retired_kind(&proposal)?]).await,
        )
    }
}

/// The owner's entry of a retired kind and its grant with a retired role are refused with
/// HTTP 400. Neither moves the owner's chain.
pub(super) async fn retired_from_owner(
    root: &RelayClient,
    publisher: &Publisher,
    chain: &Chain,
) -> Result<(), String> {
    let data = publisher.data(
        &mut chain.clone(),
        data_record(StreamKind::Direct, NAMESPACE, "retired", b"lease"),
    )?;
    expect_status(
        "the owner's entry of the retired kind lease",
        400,
        root.append_values(&[retired_kind(&data)?]).await,
    )?;
    let grant = publisher.grant_until(
        &mut chain.clone(),
        Actor::generate().node_key,
        Role::Read,
        now_ms() + LONG_GRANT_MS,
    )?;
    let mut revoked = serde_json::to_value(&grant).map_err(|e| format!("encode grant: {e}"))?;
    revoked["role"] = json!("revoked");
    expect_status(
        "a grant with the retired role revoked",
        400,
        root.append_values(&[revoked]).await,
    )
}

/// `entry` as JSON with its kind changed to `lease`, a kind that no longer exists.
fn retired_kind(entry: &SignedEntry) -> Result<Value, String> {
    let mut value = serde_json::to_value(entry).map_err(|e| format!("encode entry: {e}"))?;
    value["kind"] = json!("lease");
    Ok(value)
}

fn expect_status(what: &str, status: u16, outcome: Result<(), String>) -> Result<(), String> {
    match outcome {
        Ok(()) => Err(format!("grant union: the relay stored {what}")),
        Err(error) if http_status(&error) == Some(status) => Ok(()),
        Err(error) => Err(format!(
            "grant union: {what} was refused with something other than HTTP {status}: {error}"
        )),
    }
}

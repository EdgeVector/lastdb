//! What a relay refuses in the database of the grant union, and the read of a member's two
//! devices: a signed frame of a label that is no kind of entry, or a grant with a role byte that
//! is no role (HTTP 400: neither is an entry).

use app_identity_crypto::SigningKey;
use mutation_log::{Role, SignedEntry, StreamKind};
use relay_protocol::{LogRead, LogReadRequest, ReadItem};
use serde_json::Value;

use super::{Member, Stage, LONG_GRANT_MS};
use crate::chain::{data_body, resigned, Chain, Publisher};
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
            paged.insert(entry.header().device_id.to_hex());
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

    /// A member's signed frame of a label that is no kind of entry is refused with HTTP 400.
    pub(super) async fn member_entries_refused(&self, member: &Member) -> Result<(), String> {
        let chain = Chain::new(new_device_id());
        let client = self.client(&member.actor, chain.device_id);
        let proposal = member.proposal(self.database_id, &chain, "retired")?;
        expect_status(
            "a member's frame of the label log.lease",
            400,
            client
                .append_values(&[unknown_label(&member.actor.signing_key, &proposal)?])
                .await,
        )
    }
}

/// The owner's signed frame of a label that is no kind of entry, and its grant with a role byte
/// that is no role, are refused with HTTP 400. Neither moves the owner's chain.
pub(super) async fn retired_from_owner(
    root: &RelayClient,
    publisher: &Publisher,
    chain: &Chain,
) -> Result<(), String> {
    let key = &publisher.actor.signing_key;
    let data = publisher.data(
        &mut chain.clone(),
        data_body(StreamKind::Direct, "retired", b"lease", None),
    )?;
    expect_status(
        "the owner's frame of the label log.lease",
        400,
        root.append_values(&[unknown_label(key, &data)?]).await,
    )?;
    let grant = publisher.grant_until(
        &mut chain.clone(),
        Actor::generate().node_key,
        Role::Read,
        now_ms() + LONG_GRANT_MS,
    )?;
    // A grant body ends with `role(1) ‖ until_ms(8) ‖ renew_until_ms(8)`.
    let no_role = resigned(key, &grant, None, |signed| {
        if let Some(role) = signed
            .len()
            .checked_sub(17)
            .and_then(|at| signed.get_mut(at))
        {
            *role = 9;
        }
    })?;
    expect_status(
        "a grant with a role byte that is no role",
        400,
        root.append_values(&[no_role]).await,
    )
}

/// The signed fields of `entry` signed again under `log.lease`, a label that is no kind of entry.
fn unknown_label(key: &SigningKey, entry: &SignedEntry) -> Result<Value, String> {
    resigned(key, entry, Some("log.lease"), |_| {})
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

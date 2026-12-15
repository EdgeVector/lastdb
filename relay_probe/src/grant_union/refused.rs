//! What a relay keeps and what it refuses in the database of the grant union, and the read of
//! a member's two devices. A signed frame of a label that is no kind of entry this build knows
//! is kept byte for byte from the owner and from a member with a `write` grant, and refused
//! from a member with none (HTTP 403). A grant with a role byte that is no role is no entry
//! (HTTP 400).

use mutation_log::{Role, SignedEntry, StreamKind};
use relay_protocol::{LogRead, LogReadRequest, ReadItem};

use super::{Member, Stage, LONG_GRANT_MS};
use crate::chain::{data_body, of_unknown_label, resigned, Chain, Publisher};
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

    /// A relay keeps what it does not understand. A member with a `write` grant deposits a
    /// signed frame of a label that is no kind of entry, and the relay stores it and serves the
    /// same bytes. A member with no `write` grant is refused (HTTP 403), as for a direct entry.
    pub(super) async fn member_unknown_kind(
        &self,
        writer: &Member,
        submitter: &Member,
    ) -> Result<(), String> {
        let chain = Chain::new(new_device_id());
        let client = self.client(&writer.actor, chain.device_id);
        let direct = writer.direct(self.database_id, &chain, "newer")?;
        let entry = of_unknown_label(&writer.actor.signing_key, &direct, UNKNOWN_LABEL)?;
        client
            .append(std::slice::from_ref(&entry))
            .await
            .map_err(|e| format!("grant union: a write member's frame of the label {UNKNOWN_LABEL} was not stored: {e}"))?;
        kept(&client, &writer.actor.node_key.to_hex(), &entry).await?;

        let chain = Chain::new(new_device_id());
        let client = self.client(&submitter.actor, chain.device_id);
        let direct = submitter.direct(self.database_id, &chain, "newer")?;
        let entry = of_unknown_label(&submitter.actor.signing_key, &direct, UNKNOWN_LABEL)?;
        expect_status(
            "a submit member's frame of a label that is no kind of entry",
            403,
            client.append(std::slice::from_ref(&entry)).await,
        )
    }
}

/// A label that is no kind of entry this build knows.
const UNKNOWN_LABEL: &str = "log.lease";

/// The relay stores `entry`, the first entry of its stream, as the bytes that were signed: a
/// read of the stream returns that frame, and the listing counts it as the head of the stream.
async fn kept(client: &RelayClient, writer: &str, entry: &SignedEntry) -> Result<(), String> {
    let device = entry.header().device_id.to_hex();
    let read = client.read(writer, &device, 1).await?;
    let same = read.len() == 1
        && read
            .first()
            .is_some_and(|stored| stored.frame() == entry.frame());
    if !same {
        return Err(format!(
            "grant union: a read returned {} entries, not the one frame of the label {UNKNOWN_LABEL} byte for byte",
            read.len()
        ));
    }
    let head = entry.id().to_hex();
    let listed = client.streams(writer).await?.iter().any(|stream| {
        stream.device_id == device && stream.head_seq == 1 && stream.head_hash == head
    });
    if listed {
        Ok(())
    } else {
        Err(format!(
            "grant union: the stream listing does not count the frame of the label {UNKNOWN_LABEL} as a head"
        ))
    }
}

/// The owner's signed frame of a label that is no kind of entry is stored and served as the
/// bytes that were signed, on a device stream of its own. Its grant with a role byte that is
/// no role is refused with HTTP 400 and does not move the owner's chain.
pub(super) async fn unknown_and_retired_from_owner(
    stage: &Stage<'_>,
    root: &RelayClient,
    publisher: &Publisher,
    chain: &Chain,
) -> Result<(), String> {
    let key = &publisher.actor.signing_key;
    let mut other = Chain::new(new_device_id());
    let device = stage.client(&publisher.actor, other.device_id);
    let data = publisher.data(
        &mut other,
        data_body(StreamKind::Direct, "newer", b"lease", None),
    )?;
    let entry = of_unknown_label(key, &data, UNKNOWN_LABEL)?;
    device
        .append(std::slice::from_ref(&entry))
        .await
        .map_err(|e| {
            format!(
                "grant union: the owner's frame of the label {UNKNOWN_LABEL} was not stored: {e}"
            )
        })?;
    kept(&device, &publisher.actor.node_key.to_hex(), &entry).await?;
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

fn expect_status(what: &str, status: u16, outcome: Result<(), String>) -> Result<(), String> {
    match outcome {
        Ok(()) => Err(format!("grant union: the relay stored {what}")),
        Err(error) if http_status(&error) == Some(status) => Ok(()),
        Err(error) => Err(format!(
            "grant union: {what} was refused with something other than HTTP {status}: {error}"
        )),
    }
}

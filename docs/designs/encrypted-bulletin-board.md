# Encrypted bulletin board, and invitations as two board messages

Date: 2026-12-05. Status: **review draft; not implemented**.
This design makes the ExeMem encrypted bulletin board its own project. There is
**one kind of board**: every item is addressed to a public key, encrypted to that
key, and lives at most **one day**. People invitations are two such messages.
Gossip contact cards are the same kind of item. ExeMem stores ciphertext it
cannot read and decides nothing.

Merging this document changes no running service, approves no implementation
and approves no deployment.

Builds on:

- [Bulletin cloud contract v1](encrypted-bulletin-cloud-contract-v1.md), wire types in
  [`contracts/exemem_cloud_api/src/bulletin.rs`](../../contracts/exemem_cloud_api/src/bulletin.rs)
  (PR 2246). Paid posting is decision `decision-2026-12-05-bulletin-posting-paid-exemem`.
- [R2 gossip replication](gossip-replication.md) and the
  [gossip protocol 1.1 contract](gossip-protocol-v1.md).
- [Publisher-online invitations](publisher-online-invites.md), decision
  `decision-2026-12-04-publisher-online-invites`.
- The org-brain design `design-exemem-encrypted-message-relay-20261204`
  (send / receive / ack mailbox). This board replaces it (section 8).

## 1. The idea

An item on the board is a sealed letter with an address on the envelope.

- **Address (the mailbox):** a hash of the recipient's public key and the UTC
  date. The mailbox changes every day.
- **Contents:** encrypted to the recipient's public encryption key, and signed
  by the sender. Only the recipient can read it. Only the sender could have
  written it.
- **Life:** the sender picks an expiry of at most 24 hours. After that the item
  is gone.
- **Reading:** the recipient lists today's and yesterday's mailboxes. It
  remembers which items it already handled until they expire.

That one shape covers everything LastDB needs:

| Use | To | From | Lifetime |
| --- | --- | --- | --- |
| Invitation Join request | the publisher's key (from the link) | the recipient | up to 24 h, reposted while the invite is open |
| Invitation acceptance | the recipient's key (from its Join) | the publisher | up to 24 h, resent on request |
| Gossip contact card | the database's board key | each member device | 2 min, renewed every 60 s |

There is no rendezvous board, no board policy, no board creation step, no
per-database permission check in ExeMem and no separate mailbox service.

## 2. Goals and non-goals

Goals:

1. One reusable bulletin project: service, contract, client library and item
   format, with no app-specific logic in ExeMem.
2. One item shape for every use: addressed, encrypted, signed, expiring.
3. Invitations without any direct connection between the two devices. The
   publisher only has to come online within the item lifetime.
4. ExeMem never learns an invitation token, a database read key or any plaintext.

Non-goals:

- Long-term storage. Nothing lives on the board longer than a day.
- Bulk data. Mutation logs come from R2, file blobs from B2.
- Multi-device invitation failover, automatic app install and link opening.
  These stay deferred, as in the publisher-online design.
- Any change to grants, the signed log, admission or record rules.

## 3. The project

| Part | Home | Owns |
| --- | --- | --- |
| Wire contract | `contracts/exemem_cloud_api/src/bulletin.rs` | Routes, DTOs, limits, error codes. The OpenAPI snapshot gate applies. |
| Item contract | new `contracts/bulletin_item` crate | Address derivation, the sealed envelope, signing domains and the item body types. Pure Rust, no I/O. |
| ExeMem service | `exemem-infra` handler + one DynamoDB table with TTL | Authentication, payment check on Put, revision fences, read-time expiry, rate and size limits. It never opens an envelope. |
| Client library | new `lastdb_node` module `bulletin` | Seal / open, post and renew, list and delete, local fences, polling with backoff. Gossip and People use only this API. |

## 4. Wire contract

This replaces the board-scoped types merged in PR 2246. Nothing is deployed, so
there is no compatibility cost.

### Keys and addresses

Every party that receives items has an **address key pair**: an Ed25519 signing
key and an X25519 encryption key, bound together by a signed contact.

- A node's address keys are its node identity keys. The People contact already
  carries both.
- A database's address keys are derived from the database read key with
  HKDF-SHA256 (`info = "lastdb-bulletin-database-key-v1" ‖ transport epoch`).
  Every current member holds them.

### Daily mailbox

```
mailbox(key, day) = SHA-256("lastdb-bulletin-mailbox-v1" ‖ 0x00 ‖ ed25519_public_key ‖ 0x00 ‖ day)
day               = UTC date of posting, "YYYY-MM-DD"
```

- **Sender:** posts to `mailbox(recipient key, today)` with an expiry of at
  most 24 hours, so an item never outlives the day after it was posted.
- **Recipient:** lists `mailbox(own key, today)` and `mailbox(own key, yesterday)`.
  Within 10 minutes of midnight it also lists tomorrow's, to absorb clock skew.
- **What it buys.** ExeMem stores only hashes. It cannot tell whose mailbox it
  is unless it already knows that public key, and it cannot link one day's
  mailbox to the next from the mailbox values. The mailbox is also the natural
  partition for a one-day TTL: a whole day's partition empties itself.
- **What it does not buy.** Anyone who knows the public key can compute the
  mailbox; a sender must, to post. They can count items there but cannot read
  them. ExeMem can still link days by which authenticated account lists them.

No list proof is needed. A signature by the recipient key would reveal the key
to ExeMem and link the days, which is what the daily mailbox avoids.

### Routes

| POST route | Request | Response | Who may call |
| --- | --- | --- | --- |
| `/bulletin/v1/put` | `to`, `slot`, `expected_revision`, `expires_at_ms`, `envelope` | `revision`, `item_id` | Any authenticated paid account (section 9 on Join). |
| `/bulletin/v1/list` | `to`, `cursor`, `limit` | `items`, `next_cursor` | Any authenticated account. |
| `/bulletin/v1/delete` | `to`, `slot`, `expected_revision`, `expires_at_ms` | `revision`, `deleted` | The sender of that item. |

- `to` is a daily mailbox value. `from` is the authenticated sender account id;
  ExeMem sets it, a client cannot.
- An item key is `(to, from, slot)`. A sender replaces its own item only at the
  expected revision. A contact card reuses one slot (its device id); a message
  uses a fresh random slot with `expected_revision = "0"`.
- Recipients do not delete. Items expire. A recipient keeps the ids of handled
  items locally until their expiry, so it never processes one twice.
- No Get route: a recipient lists its mailbox. No board id and no epoch.
- Limits: 32 KiB per envelope, `expires_at_ms` at most **24 hours** ahead,
  16 items and 256 KiB per page, a cap on live items per `to` and per sender.
- Errors: the existing set (`invalid`, `unauthorized`, `expired`, `conflict`,
  `too_large`, `quota`, `rate_limited`, `retry`) plus `PAID_ACCOUNT_REQUIRED`.

### Storage

One DynamoDB table. Partition key `to`, sort key `from#slot`. A fence item per
`(to, from, slot)` holds the revision; the payload item carries TTL.
`TransactWriteItems` updates both. Expiry and deletion never reset a used slot,
so an old item cannot come back. Because a mailbox lives only two days, the
fence can carry a TTL too: set it a few days after the mailbox's day, when no
writer can target that mailbox any more. DynamoDB TTL is only eventual cleanup;
the service checks `expires_at_ms` on every List.

### Envelope

```
header = { version: 1, to, slot, revision, expires_at_ms, item_type }
inner  = Signed<ItemBody>                       // existing Signed<T>, sender's node key
wire   = header || seal(recipient_x25519, JCS(inner), ad = JCS(header))
```

- `seal` is the existing ExeMem recipient-encryption primitive, unchanged.
- `revision` is `expected_revision + 1`, so the signature and the encryption
  both bind it; ExeMem cannot replay an old item into a newer revision.
- The recipient checks that the header matches the service metadata, then the
  sender's signature, then the item body rules.

## 5. Invitations

Every rule in the publisher-online design stays: one creating device decides,
the first valid recipient is bound once and durably, the grant is ordinary and
published before acceptance, a used invite never reopens, cancel works only
before binding, and secrets stay local. This section replaces only the transport.

### Steps

```
Publisher daemon                     ExeMem board                   Recipient daemon
----------------                     ------------                   ----------------
create invite (local record);
link = signed invite + token T
  + publisher address keys
                                                                    paste link, press Join
                                     ◀── put to=mailbox(publisher, today):
                                         JoinRequest (sealed, signed)
list own mailboxes (on start,
then every 30 s while invites open)
  ──▶ JoinRequest
validate, bind once, sign grant,
publish grant (signed-log path)
put to=mailbox(recipient, today):
  JoinAccepted ──▶
                                                                    list own mailboxes
                                     ──▶ JoinAccepted
                                                                    verify, attach database,
                                                                    fetch logs from R2
```

1. **Create.** People `create_invite` saves the private record as today. The
   link carries the publisher-signed invite (which names the publisher's node
   keys, device, database, role and expiry) and the token `T`. Nothing is posted.
   **Invite ready** needs no network step beyond publishing the database.
2. **Join.** The recipient daemon verifies the signed invite, then posts a
   `JoinRequest` to the publisher's address: invite hash, `T`, a stable
   `request_id`, and the recipient's signed contact (its own address keys).
   It is signed by the recipient and sealed to the publisher. Only the
   publisher can read `T`. The app shows **Waiting for publisher**.
3. **Keep it posted.** While the invite is unexpired and no answer has arrived,
   the recipient reposts the same request (same `request_id`, same body) to
   the new day's mailbox before the old item expires. A publisher offline for
   days still finds it.
4. **Decide.** The publisher daemon lists its address when it starts and every
   30 seconds while it has open invites. For each `JoinRequest` it applies every
   existing check: exact saved invite, token, recipient signature and contact,
   expiry, atomic single binding, the fixed grant operation id with its
   idempotency marker, and publication of the grant before acceptance.
5. **Accept.** The publisher posts `JoinAccepted` to the recipient's address:
   invite and request ids, recipient, database, exact grant reference and join
   material. Signed by the publisher, sealed to the recipient. It keeps the
   acceptance locally, as the publisher-online design already requires, and
   marks the `JoinRequest` item handled.
6. **Receive.** The recipient lists its mailboxes, opens and verifies the
   acceptance, attaches the database, and then deletes its own `JoinRequest`
   (it is the sender of that item), so the publisher stops seeing it.
7. **Lost or expired acceptance.** If the recipient sees nothing, its reposted
   `JoinRequest` reaches the publisher again. Same `request_id` from the bound
   recipient means the publisher re-sends the saved acceptance. Nothing new is
   granted.
8. **Someone else's Join.** After binding, a different recipient gets a
   `JoinRefused { reason: already_used }` item. Cancellation and expiry answer
   the same way (`cancelled`, `expired`).
9. **Cancel.** Saved locally first, as today. Later Join requests get
   `JoinRefused { cancelled }`.

### What this removes from the earlier drafts

- The ExeMem mailbox (send, receive, ack handles, dedup markers, queues,
  per-message billing) and the recipient's temporary reply address.
- The rendezvous board, its read capability and the board kinds.
- Any need for the two devices to connect to each other. Invitations work
  between any two devices that can reach ExeMem.

ExeMem still sees who posted to which address and when. It cannot read `T`,
forge a Join or an acceptance, or choose who is accepted.

## 6. Gossip discovery

Contact cards are items addressed to the database's board key (section 4).

- A paid member device posts its contact card with `slot = device_id`, a
  2-minute expiry, and renews it every 60 seconds with jitter.
- Cards go to the database key's daily mailbox. A card posted at 23:59 lives
  2 minutes into the next day, so members list today's and yesterday's
  mailboxes, verify each card's signature against the sender's node key and
  the grants they already have, and cache verified cards.
- The card body is the existing gossip `ContactBody` with its scope moved into
  the envelope header. The gossip contract's own `RegisterContact`,
  `DiscoverContacts`, `ContactLease`, `RegisteredContact` and `DiscoveryPage`
  are removed, so discovery has one owner.
- Every hint, head page, file chunk and forward still goes through
  `authorize_recipient`. A card grants nothing.

**Trade-off to accept.** ExeMem no longer checks database grants. A former
member still holds the derived key, so it can compute and list the database mailbox and see
current members' contact addresses until the database read key changes. It still
cannot receive any data: each peer checks current grants before sending. This
is the cost of one board kind with no per-board policy.

**Unpaid members** can list and read but cannot post a card. They connect out
to paid peers. R2 catch-up works for everyone.

## 7. Peer connections for gossip

Invitations no longer need peer connections. Gossip still does. The gossip
design's choice stays: libp2p QUIC, node keys bound through `PeerBinding`,
AutoNAT, DCUtR hole punching and circuit relay. A node dials a card's direct
addresses first, then hole punches through a relayed address, then uses a
relay. Relays carry only end-to-end encrypted bytes in short, small circuits
and store nothing. Which relays to run is a decision for the gossip transport
stage, not for this board.

## 8. The message relay design

The org-brain mailbox design (`design-exemem-encrypted-message-relay-20261204`)
is replaced by this board: an addressed, encrypted, expiring item is the
message. Its envelope ideas carry over; its queues, ack handles and dedup markers
do not. Mark it superseded with a pointer here.

## 9. Decisions for Tom

1. **Who pays for a Join post.** Paid posting means an unpaid recipient cannot
   post its `JoinRequest`. Options:
   - (a) Keep it strict: both sides need a paid account.
   - (b) Allow a Put when the sender is paid **or** the `to` mailbox belongs to
     a paid account. The publisher's account then covers incoming Joins. With
     daily mailboxes, the publisher daemon registers each day's mailbox value
     with its account when it first lists it (one call a day, and only while it
     has open invites). ExeMem learns nothing new: it already sees which account
     lists the mailbox.
   Recommendation: (b), so invited people can join for free.
2. **Former members and contact cards.** Accept the trade-off in section 6
   (former members can see contact addresses until the read key changes), or
   keep a server-side grant check for database addresses only?
3. **Supersede the mailbox design** in favour of this board?

## 10. Delivery stages

Each stage ends with a live proof on DEV using CI product operations and
synthetic data. Tests stay retired. LastDB builds run in CI only.

| Stage | Work | Proof |
| --- | --- | --- |
| 1. Contracts | Replace the board-scoped DTOs in `exemem_cloud_api` with the addressed routes; add `contracts/bulletin_item`; remove the gossip discovery operations; OpenAPI snapshot. | CI compile, snapshot gate, review. |
| 2. Service | ExeMem handler and table; payment check; fences; read-time expiry; limits. Add the handler and table to `config/unified-failure-review.toml`. | DEV: post, replace, list, delete; unpaid post refused; another account's delete refused; expired item hidden; stale revision refused; items found across a UTC midnight. |
| 3. Client library | `lastdb_node::bulletin`. | DEV: two synthetic nodes exchange sealed items and contact cards. |
| 4. Invitations | People `create_invite` / `join` / `status` / `cancel` on the board. | DEV: join; publisher offline then online; two recipients race; lost acceptance; cancel; expiry. One recipient, one grant, usable canvas. |
| 5. Gossip discovery | Gossip lists and posts contact cards. | Part of the gossip implementation proof. |

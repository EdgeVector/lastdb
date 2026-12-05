# Encrypted bulletin board, and invitations as one board message

Date: 2026-12-05. Status: **review draft; not implemented**.
This design makes the ExeMem encrypted bulletin board its own project. There is
**one kind of board**: every item is addressed to a public key, encrypted to that
key, and lives at most **one day**. A People invitation is one such message, from the publisher to the receiver.
Gossip contact cards are the same kind of item. ExeMem stores ciphertext it
cannot read and decides nothing.

Merging this document changes no running service, approves no implementation
and approves no deployment.

Builds on:

- [Bulletin cloud contract v1](encrypted-bulletin-cloud-contract-v1.md), wire types in
  [`contracts/exemem_cloud_api/src/bulletin.rs`](../../contracts/exemem_cloud_api/src/bulletin.rs)
  (PR 2246). Paid posting is decision `decision-2026-12-05-bulletin-posting-paid-exemem`; only the sender pays (`decision-2026-12-05-bulletin-sender-pays`).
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
| Invitation (with a signed grant) | the receiver's key | the publisher | up to 24 h, reposted daily until accepted or expired |
| Gossip contact card | the database's board key | each member device | 2 min, renewed every 60 s |

There is no rendezvous board, no board policy, no board creation step, no
per-database permission check in ExeMem and no separate mailbox service.

## 2. Goals and non-goals

Goals:

1. One reusable bulletin project: service, contract, client library and item
   format, with no app-specific logic in ExeMem.
2. One item shape for every use: addressed, encrypted, signed, expiring.
3. Invitations as one message, with no direct connection between devices and
   no paid account for the receiver.
4. ExeMem never learns a database read key or any plaintext.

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
| `/bulletin/v1/put` | `to`, `slot`, `expected_revision`, `expires_at_ms`, `envelope` | `revision`, `item_id` | Any authenticated paid account. Only the sender pays; the receiver needs no paid account. |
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

An invitation is **one message from the publisher to the receiver**, addressed
and encrypted to the receiver's public key. Only the sender pays (decision
`decision-2026-12-05-bulletin-sender-pays`), so the receiver needs no paid
account and never posts anything.

Because the publisher addresses the message to a known key, it already knows
who the recipient is. It signs an ordinary named grant at once, while it is
online. There is no link token, no Join request, no first-claim race and no
single-use binding: the grant names one person from the start.

### Getting the receiver's key

The publisher needs the receiver's signed contact (node signing key and
encryption key). Either:

- the receiver is already a People contact, or
- the receiver sends a **contact link** from People (**Copy my contact**). It
  holds only the receiver's signed contact. It is not secret: it lets someone
  write to you, nothing more.

The publisher's app shows the contact's name and key fingerprint before it
invites, as People does for contacts today.

### Steps

```
Publisher daemon                         ExeMem board                 Receiver daemon
----------------                         ------------                 ---------------
"Invite" a known contact
sign ordinary named grant,
publish grant (signed-log path)
put to=mailbox(receiver, today):
  Invitation (sealed, signed)  ───────▶
                                                                      list own mailboxes
                                         ───────▶ Invitation
                                                                      verify; show "Accept"
                                                                      accept → attach database,
                                                                      fetch logs from R2
repost to the new day's mailbox
until accepted or invite expiry
```

1. **Invite.** In People or VectorPlace the publisher picks a contact and
   presses **Invite**. The publisher daemon signs an ordinary named grant for
   that contact's node key, with the chosen role and membership lifetime, and
   publishes it through the normal signed-log path.
2. **Send.** After publication, the daemon posts an `Invitation` to
   `mailbox(receiver key, today)`: invite id, database identity, role, the exact
   grant reference and the join material the receiver needs to attach. Signed
   by the publisher, sealed to the receiver's encryption key. ExeMem sees a
   hash and ciphertext.
3. **Receive.** The receiver daemon lists today's and yesterday's mailboxes on
   start and every few minutes. It opens the item, checks the publisher's
   signature, and checks that the grant names this node. The app shows
   **«Name» invited you to «canvas» — Accept / Ignore**. An invitation from a
   key that is not a contact shows the fingerprint and asks before accepting.
4. **Accept.** Accepting is local: the receiver attaches the database with the
   grant it already has, then loads the data from R2. Nothing is posted back.
5. **Keep it delivered.** Items live at most a day, and the receiver may be
   offline for longer. The publisher daemon reposts the same invitation to each
   new day's mailbox until the invite expires (default 7 days), or until it sees
   the receiver as a member (for example, a contact card from it on the database
   mailbox). Reposting never changes the grant.
6. **Cancel.** The publisher removes the member with the normal membership
   removal rules and stops reposting. It also deletes its own invitation item.

The publisher must be online to invite, because it signs the grant. That is
the decision of 2026-12-04, and here it costs nothing: the publisher is at the
keyboard when it presses **Invite**. The receiver can be offline for up to the
invite window.

### What this removes from the earlier drafts

- The invitation link, its bearer token and token verifier.
- The Join request, single-use binding, **Already used**, the one-coordinator
  worker and the recoverable bind-then-grant journal.
- The acceptance message and its recovery protocol.
- The ExeMem mailbox, the rendezvous board and any device-to-device connection.

What stays from the publisher-online design: an ordinary publisher-signed
grant, publication before the invitation is sent, normal grant expiry and
removal, and secrets kept local.

### What it costs

The receiver has to hand over its contact first, so "send a link to anyone" is
now two small steps: the receiver sends **Copy my contact**, then the publisher
presses **Invite**. A link that works for an unknown person would need the
receiver to post a Join, and receivers are not required to pay.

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

Settled 2026-12-05: only the sender of an item pays; receivers need no paid
account (`decision-2026-12-05-bulletin-sender-pays`).

1. **Contact first, then invite.** Accept that an invitation needs the
   receiver's contact (an existing People contact or a **Copy my contact**
   link), replacing the link-to-anyone flow with its Join request?
2. **Former members and contact cards.** Accept the trade-off in section 6
   (former members can see contact addresses until the read key changes), or
   keep a server-side grant check for database mailboxes only?
3. **Supersede the mailbox design** in favour of this board?

## 10. Delivery stages

Each stage ends with a live proof on DEV using CI product operations and
synthetic data. Tests stay retired. LastDB builds run in CI only.

| Stage | Work | Proof |
| --- | --- | --- |
| 1. Contracts | Replace the board-scoped DTOs in `exemem_cloud_api` with the addressed routes; add `contracts/bulletin_item`; remove the gossip discovery operations; OpenAPI snapshot. | CI compile, snapshot gate, review. |
| 2. Service | ExeMem handler and table; payment check; fences; read-time expiry; limits. Add the handler and table to `config/unified-failure-review.toml`. | DEV: post, replace, list, delete; unpaid post refused; another account's delete refused; expired item hidden; stale revision refused; items found across a UTC midnight. |
| 3. Client library | `lastdb_node::bulletin`. | DEV: two synthetic nodes exchange sealed items and contact cards. |
| 4. Invitations | People and VectorPlace **Copy my contact**, **Invite** a contact, receive / accept / ignore, publisher daily repost and cancel. | DEV: an unpaid receiver accepts an invitation from a paid publisher; receiver offline for two days then online; unknown sender shown with fingerprint; cancel stops reposts; usable canvas after accept. |
| 5. Gossip discovery | Gossip lists and posts contact cards. | Part of the gossip implementation proof. |

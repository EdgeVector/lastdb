# Encrypted dynamic mailbox

Date: 2026-12-05. Status: **review draft; not implemented**.

Every LastDB node has a mailbox on ExeMem whose address **changes every
day**: the hash of a public key and the UTC date. A
sender seals an item to the receiver's public key and puts it at that address.
The receiver reads **only its own address**, with one keyed read, and signs
every read with its node key so ExeMem can check that it is the owner. Nothing
ever lists other mailboxes or all messages, and ExeMem stores only hashes and
ciphertext.

The mailbox has two uses:

1. **Invitations.** The publisher puts one sealed invitation, carrying an
   already signed grant, in the receiver's mailbox.
2. **Finding peers again.** A node sends its signed contact card to the
   mailboxes of the nodes it shares a database with, after checking each one's
   current grant. A node uses the cards in its own mailbox only when it starts
   or has lost its peers. Normal gossip spreads cards between connected peers.

Only nodes have mailboxes. Databases do not.

Merging this document changes no running service, approves no implementation
and approves no deployment.

Builds on and replaces parts of:

- [Bulletin cloud contract v1](encrypted-bulletin-cloud-contract-v1.md) and
  [`contracts/exemem_cloud_api/src/bulletin.rs`](../../contracts/exemem_cloud_api/src/bulletin.rs)
  (PR 2246, contract only, not deployed). This design replaces its board model.
- [R2 gossip replication](gossip-replication.md) and the
  [gossip protocol 1.1 contract](gossip-protocol-v1.md). This design owns
  discovery for them.
- [Publisher-online invitations](publisher-online-invites.md). This design
  replaces its link, Join request and mailbox; ordinary publisher-signed grants stay.
- The org-brain message relay design `design-exemem-encrypted-message-relay-20261204`,
  which this design supersedes (`decision-2026-12-05-mailbox-replaces-message-relay`).

Decisions it follows:

| Decision | Effect here |
| --- | --- |
| `decision-2026-12-04-publisher-online-invites` | The publisher's device signs the grant. It is online when it presses **Invite**. |
| `decision-2026-12-04-dynamodb-discovery-board` | DynamoDB with TTL is the store (section 12 checks this against R2). |
| `decision-2026-12-05-bulletin-posting-paid-exemem` | Putting an item needs a currently paid account. |
| `decision-2026-12-05-contact-first-invitations` | An invitation goes to a known contact. There is no link-to-anyone flow. |
| `decision-2026-12-05-bulletin-sender-pays` | Only the sender pays. Reading needs no paid account. |
| `decision-2026-12-04-gossip-recipient-grants` | Each node checks the receiver's grant before it gossips anything. A mailbox item grants nothing. |

## 1. Words

| Word | Meaning |
| --- | --- |
| **mailbox key pair** | An Ed25519 signing key and an X25519 encryption key, bound by a signed contact. A node uses its node identity keys. Only nodes have mailboxes. |
| **mailbox** | `SHA-256("lastdb-mailbox-v1" ‖ 0x00 ‖ ed25519_public_key ‖ 0x00 ‖ "YYYY-MM-DD")`, for one UTC day. |
| **item** | One sealed, signed envelope in a mailbox, at most 32 KiB, living at most 24 hours. |
| **sender** | The authenticated, paid ExeMem account that puts an item. |
| **receiver** | Whoever holds the mailbox key pair. It reads and opens items. |
| **contact** | A signed statement of a node's mailbox keys and, optionally, its peer addresses. Not secret. |

## 2. Keys and addresses

### Node mailbox

A node's mailbox key pair is its existing node identity: the Ed25519 node key
and the X25519 encryption key already in its People contact. No new key.

### The daily address

```
mailbox(key, day) = SHA-256("lastdb-mailbox-v1" ‖ 0x00 ‖ ed25519_public_key ‖ 0x00 ‖ day)
```

`ed25519_public_key` is the raw 32 bytes. `day` is the UTC date as 10 ASCII
bytes, `YYYY-MM-DD`. The signed read request (section 4) carries `day` as the
same string, so the node and ExeMem derive the same address.

- A **sender** puts to `mailbox(receiver key, today)`, with an expiry at most
  24 hours ahead. An item therefore never lives past the day after it was put.
- A **receiver** reads `mailbox(own key, today)` and `mailbox(own key, yesterday)`.
  Within 10 minutes of a UTC midnight it also reads tomorrow's, to absorb clock skew.
- Anyone who knows the public key can compute the address (a sender must) and
  put to it with a paid account. Only the owner can read it: every read is
  signed by the node key (section 4).
- The date does **not** hide anything from ExeMem. Every signed read carries the
  node public key, so ExeMem can compute that node's address for any day and
  link the days. With the `from` account on each put, ExeMem sees which sender
  account writes to which node key (section 9).
- What the daily address still gives: a copy of the stored data, taken without
  the read traffic, cannot be tied to a node unless its key is known, and an
  address stops collecting items after its day.

## 3. The item

```
header = { version: 1, mailbox, slot, revision, expires_at_ms, item_type }
inner  = Signed<ItemBody>                        // existing Signed<T>, sender's node key
wire   = header ‖ seal(receiver_x25519, JCS(inner), associated_data = JCS(header))
```

- `seal` is the existing ExeMem recipient-encryption primitive. No new cryptography.
- `revision = expected_revision + 1`, so the signature and the encryption both
  bind it. ExeMem cannot replay an old item as a newer one.
- The receiver opens an item only if its header matches the service metadata,
  the seal opens, the signature verifies, and the expiry has not passed.

Item types:

| `item_type` | To | Body |
| --- | --- | --- |
| `invitation` | a node mailbox | invite id, database identity, role, exact grant reference, join material, the publisher's contact card |
| `contact_card` | another member's node mailbox | node key, device id, session id, transport key hash, direct and relayed peer addresses, expiry |

## 4. The ExeMem service

Three routes. Every request names **exactly one mailbox**. There is no route
that lists mailboxes, scans the store or reads more than one address.

| POST route | Request | Response | Who may call |
| --- | --- | --- | --- |
| `/mailbox/v1/put` | `mailbox`, `slot`, `expected_revision`, `expires_at_ms`, `envelope` | `revision`, `item_id` | An authenticated account that is **currently paid**. |
| `/mailbox/v1/read` | `read_request` (below), `signature` | `items`, `next_cursor` | Any authenticated account (paid or not) holding the **node key of that mailbox**, proved by `signature`. |
| `/mailbox/v1/delete` | `mailbox`, `slot`, `expected_revision`, `expires_at_ms` | `revision`, `deleted` | The sender of that item only. |

- ExeMem sets `from` (the sender's account) from authentication. An item key is
  `(mailbox, from, slot)`. A contact card reuses one slot (its device id) and
  replaces itself at the expected revision. An invitation uses a fresh random slot.
- `read` returns the live items of one mailbox, a page at a time. In a normal
  mailbox there are only a few, so one call returns all of them.
- Receivers never delete. Items expire. A receiver keeps the ids of handled
  items locally until they expire, so it never handles one twice.
- Errors: `invalid`, `unauthorized`, `clock_skew`, `expired`, `conflict`,
  `too_large`, `quota`, `rate_limited`, `retry` and `PAID_ACCOUNT_REQUIRED`, in
  the existing `CloudApiError` envelope.

### Signed reads

Every read proves that the caller owns the mailbox:

```
read_request = { version: 1, node_public_key, account_id, day, cursor, limit, issued_at_ms }
signature    = Ed25519(node private key,
                       "lastdb-mailbox-read-v1" ‖ 0x00 ‖ JCS(read_request))
```

ExeMem checks, in this order:

1. `issued_at_ms` is within 10 minutes of ExeMem's clock. Otherwise it answers
   `clock_skew` with its own time in `server_time_ms`, so the node can correct
   its clock and retry. The window matches the 10 minutes around midnight in
   which a receiver also reads the next day (section 2). This answer is the same
   for every mailbox, so it says nothing about any mailbox.
2. The signature verifies against `node_public_key`.
3. `account_id` is the authenticated caller's account.
4. `day` is yesterday, today or tomorrow by ExeMem's UTC clock.
5. ExeMem computes `mailbox(node_public_key, day)` itself and reads that
   address. The caller never names a mailbox value, so it cannot read anyone
   else's.

If check 2, 3 or 4 fails, ExeMem answers `unauthorized` without saying whether
the mailbox has items.

A copied request works only for the account that the node signed it for, only
for 10 minutes, only over TLS, and only returns sealed items that the same node
can already read. No nonce store is needed. The node key is the one in the
node's People contact; ExeMem needs no registration and keeps no table of keys.

### Storage

One DynamoDB table:

| Item | Partition key | Sort key | Holds | TTL |
| --- | --- | --- | --- | --- |
| payload | `mailbox` | `from#slot` | revision, expiry, envelope | expiry, rounded up to seconds |
| fence | `mailbox` | `fence#from#slot` | latest revision, deleted flag | 3 days after the mailbox's day |

`read` is one DynamoDB Query on the partition key `mailbox`, returning payload
items only and dropping any past `expires_at_ms`. `put` and `delete` update the
payload and its fence together with `TransactWriteItems`, conditional on the
expected revision, so an expired or deleted slot can never come back with an
old item. DynamoDB TTL is only eventual cleanup; the expiry check on every read
is what hides old items.

## 5. When nodes read their mailboxes

A node reads **its own mailbox** (today and yesterday) when the daemon starts,
when People or VectorPlace comes to the front, and then every 60 seconds.
Invitations are handled at once. Contact cards are kept, and used only when the
node has fewer than 6 live peers for a database.

### Sending contact cards

A node with a paid account sends its contact card to the mailbox of each
**card recipient**:

- every node it shares an attached database with (the owner and each grantee);
- whose current grant or ownership passes `authorize_recipient`, the same check
  as any gossip. A card is a disclosure of addresses, so a node whose grant has
  ended gets no new card;
- deduplicated across databases and capped at 64, most recently connected first.
  Gossip covers anyone past the cap.

It sends a card when the daemon starts, when its addresses change, and once per
UTC day while it runs. Each card lives 24 hours and uses `slot = device id`, so
a new card replaces the old one in that mailbox. A receiver therefore holds at
most one current card from each sender device.

For a node with K card recipients that is about K puts a day, plus one round
per address change.

## 6. Use case 1: invitations

![Invitation sequence](encrypted-mailbox-invite.svg)

*FIG. 1 — Bob gives Alice his contact, Alice invites him, Bob accepts and joins.*

### What happens, in order

**Before anything:** Alice and Bob each run LastDB. Alice has a paid ExeMem
account. Bob does not need one.

1. **Bob shares his contact.** In People, Bob presses **Copy my contact** and
   sends the link to Alice any way he likes (chat, email). The link holds Bob's
   signed contact: node key, encryption key, display name. It is not secret.
   If Alice and Bob are already People contacts, skip this step.
2. **Alice invites.** Alice opens the canvas, picks Bob and presses **Invite**.
   Her app shows Bob's name and key fingerprint first.
3. **Alice's node signs the grant.** It signs an ordinary named grant for Bob's
   node key, with the chosen role and membership end, and publishes it through
   the normal signed-log path to R2. The grant now exists before any message.
4. **Alice's node puts the invitation.** It builds an `invitation` item: invite
   id, database identity, role, the exact grant reference, the join material,
   and Alice's current contact card. It signs it, seals it to Bob's encryption
   key and puts it in `mailbox(Bob, today)`. ExeMem charges Alice's account.
5. **Bob's node reads its mailbox.** At its next check (at most 60 seconds, or
   at once when Bob opens People), it reads `mailbox(Bob, today)` and
   `mailbox(Bob, yesterday)`, opens the item, checks Alice's signature, and
   checks that the grant names Bob's node key.
6. **Bob decides.** The app shows **Alice invited you to «canvas» — Accept /
   Ignore**. An invitation from someone who is not a contact shows the key
   fingerprint and asks Bob to confirm.
7. **Bob accepts.** Accepting is local; nothing goes back through the mailbox.
   Bob's node attaches the database with the grant and join material, and starts
   catching up from R2 (section 7 shows the rest).
8. **Alice's node sees Bob arrive.** When Bob's node opens an authenticated peer
   session to Alice's node for this database, Alice's node marks the invitation
   delivered.

### Keeping it delivered

An item lives at most a day, and Bob may be away longer. Until Alice's node
marks the invitation delivered, it puts the same invitation (same invite id,
same grant) in each new day's `mailbox(Bob, today)`, refreshing the contact card
inside it. It stops at the invite's end, 7 days by default. Reposting never
changes the grant. If Alice's node is offline at the day change, it reposts when
it comes back.

### Cancel and ignore

- **Cancel:** Alice's node stops reposting, deletes its current invitation item,
  and does not renew Bob's grant. Grants only add, so the grant itself runs to
  its end time, as with removing any member today.
- **Ignore:** nothing is sent. Bob's node remembers the invite id and does not
  ask again. Alice's node stops at the invite's end.

## 7. Use case 2: gossip discovery and rejoin

![Discovery sequence](encrypted-mailbox-discovery.svg)

*FIG. 2 — Bob's first peer comes from the invitation; other peers come from
gossip; cards in Bob's own mailbox are only for rejoining.*

### First peer

A new member has no peers. The invitation solves this: it carries Alice's
contact card, so Alice's node is Bob's first peer.

1. Bob's node dials Alice's addresses from the card: direct first, then a hole
   punch through a relayed address, then a relay. The session must present the
   transport key the card names, and both sides sign the gossip `PeerBinding`.
2. Alice's node checks Bob's current read grant (`authorize_recipient`) before it
   sends him anything.
3. If Alice's card is stale (her addresses changed, or she is offline), Bob's
   node uses the cards in **its own mailbox**. Once Bob's grant is published,
   other paid members see it and send him their cards, as for any member. Bob
   dials the live ones. If no member is online, Bob still has the data from R2;
   gossip starts when a member comes online.

### More peers, through gossip

Connected members exchange the contact cards they hold, over their existing
sessions, as the gossip design already says. Each node verifies every card's
signature and keeps up to 6 live peers per database, rotating one at random
from time to time to heal splits. In steady state no node reads a mailbox for
discovery: everything time-sensitive moves over peer connections.

### Rejoin

When a node restarts, or loses all its peers, it first tries the cards it
cached. If none answers, it reads its own mailbox for today and yesterday,
dials the cards members sent it in the last day, and is back in gossip.

### Unpaid members

Only paid members send cards. An unpaid member receives cards in its own
mailbox and dials out to paid members, and other members learn its address
through gossip. A node that has lost every peer cannot find an unpaid member
until that member dials out again.

## 8. Peer connections

Peers use libp2p with QUIC, transport keys bound to node keys by `PeerBinding`,
AutoNAT to learn reachability, DCUtR hole punching, and circuit relays. A node
dials a card's direct addresses first, then hole punches through a relayed
address, then stays on the relay. Relays carry short, small circuits of
end-to-end encrypted bytes and store nothing. Logs come from R2 and file blobs
from B2, never through a relay. Which relays to run is decided in the gossip
transport stage, not here.

## 9. Security and privacy

| Party | Learns | Cannot |
| --- | --- | --- |
| ExeMem | Hashed mailbox values, sizes, times, which account put to each mailbox, and, from signed reads, which node public key owns each mailbox. Together: which sender account writes to which node key, on every day. | Open items, forge an item a receiver accepts, grant access. It will not serve a mailbox to anyone but its owner; that is its own rule, and the seal is what protects the items if it breaks it. |
| Someone who knows Bob's public key | Nothing about Bob's mailbox: reads need Bob's node key. | Read or open items, or put items without a paid account. |
| A former member | Cards that members sent it before its grant ended, until they expire (at most 24 hours). | Receive new cards or any data: every sender checks current grants first. |
| A relay | Peer ids, IP addresses, timing and byte counts. | Read or change a session. |

- **Spam:** only paid accounts can put; per-sender rate limits and a cap of live
  items per mailbox apply. A receiver shows unknown senders by fingerprint and
  never acts on an item without the user.
- **Withheld items:** ExeMem can delay delivery by hiding items. That is a
  denial of service it can always do; it gains no access.
- **Replay:** for items, revision and expiry are inside the seal and the
  signature. For reads, the signed request names the account and expires after
  10 minutes (section 4).

## 10. Failure cases

| Case | Result |
| --- | --- |
| Bob is offline for three days | Alice's node reposts daily; Bob finds today's copy when he returns. |
| Alice goes offline after inviting | Bob already has the grant. He catches up from R2. Reposts resume when Alice is back. |
| Bob opens the invite after Alice's card went stale | Bob uses the cards other members sent to his own mailbox; failing that, he waits for a member to come online. |
| Clock skew at midnight | The receiver also reads the neighbouring day's mailbox within 10 minutes of midnight. |
| Node clock more than 10 minutes off | Reads get `clock_skew` with ExeMem's time; the node signs with that offset and retries. |
| Alice's account stops being paid | Her puts fail with `PAID_ACCOUNT_REQUIRED`; the app tells her. Existing items live to their expiry. |
| A mailbox is flooded | The per-mailbox cap refuses new puts; rate limits bound each sender. |
| The same invitation arrives twice | Same invite id; the receiver ignores the second. |

## 11. Limits

| Limit | Value |
| --- | --- |
| Item size | 32 KiB encoded |
| Item lifetime | at most 24 hours |
| Read page | 16 items, 256 KiB |
| Live items per mailbox | 256 |
| Node mailbox check | on start, on app focus, every 60 s |
| Contact card | sent on start, on address change and daily; 24 h lifetime; up to 64 recipients |
| Invitation repost | daily, until delivered or the invite ends (7 days default) |
| Live peers per database | 6 |

These are starting values, to be confirmed with CI product operations.

## 12. Why DynamoDB and not R2

A read is "all live items at one mailbox". In DynamoDB that is one Query on one
partition key. In R2 the items from different senders are separate objects, so
a read is a prefix listing, an R2 class A operation at about 12 times the price
of a GET, and R2 presigned URLs do not cover listing, so it goes through a
Lambda either way. Rough cost per node per month for reading two mailboxes,
at list prices:

| Check interval | R2 listing via Lambda | DynamoDB Query via Lambda |
| --- | --- | --- |
| every 2 s | ≈ $12 | ≈ $1 |
| every 60 s | ≈ $0.40 | ≈ $0.04 |

So DynamoDB stays, and nodes check every 60 seconds rather than every 2. If
instant delivery is ever needed, the cheaper path is a push notification on a
held connection, not faster polling.

## 13. Contract changes

| Where | Change |
| --- | --- |
| `contracts/exemem_cloud_api` | Replace `bulletin.rs` with `mailbox.rs`: the three routes above, 24-hour maximum expiry, no board id or epoch. Regenerate the OpenAPI snapshot. |
| new `contracts/encrypted_mailbox` | Address derivation, the item envelope, item body types, the signed read request, signing domains and checks. Pure Rust, no I/O. |
| `contracts/gossip_protocol` | Remove `RegisterContact`, `DiscoverContacts`, `ContactsDiscovered`, `ContactLease`, `RegisteredContact` and `DiscoveryPage`. `ContactBody` moves to the mailbox crate as the `contact_card` body, with its scope moved to the header. |

## 14. Delivery stages

Each stage ends with a live proof on DEV, using CI product operations and
synthetic data. Tests stay retired. LastDB builds run in CI only.

| Stage | Work | Proof |
| --- | --- | --- |
| 1. Contracts | Section 13. | CI compile, OpenAPI snapshot gate, review. |
| 2. Service | ExeMem handler and table; payment check; signed-read check; fences; read-time expiry; caps and rate limits. Add the handler and table to `config/unified-failure-review.toml`. | DEV: put, replace, read, delete; unpaid put refused; another account's delete refused; read with a wrong key, another account, a stale time or an out-of-range day refused; a node clock 9 minutes off still reads across a UTC midnight, and one 11 minutes off gets `clock_skew` and recovers; expired item hidden; stale revision refused; items found across a UTC midnight. |
| 3. Client | `lastdb_node::mailbox`: address and key derivation, seal and open, put, read, check schedule, handled-item memory. | DEV: two synthetic nodes exchange items in both directions. |
| 4. Invitations | People and VectorPlace: **Copy my contact**, **Invite**, Accept / Ignore, daily repost, cancel. | DEV: an unpaid receiver accepts an invitation from a paid publisher; receiver offline for two days, then online; unknown sender shown by fingerprint; cancel stops reposts; usable canvas after accept. |
| 5. Discovery | Contact cards sent to members' node mailboxes after the grant check; first peer from the invitation; card exchange between peers; rejoin. | Part of the gossip implementation proof. |

## 15. Decisions

All settled on 2026-12-05:

| Decision | Result |
| --- | --- |
| `decision-2026-12-05-bulletin-sender-pays` | Only the sender pays. |
| `decision-2026-12-05-contact-first-invitations` | Invitations go to a known contact; no link-to-anyone flow. |
| `decision-2026-12-05-mailboxes-belong-to-nodes` | Only nodes have mailboxes. |
| `decision-2026-12-05-mailbox-replaces-message-relay` | This design replaces `design-exemem-encrypted-message-relay-20261204`. Do not build that relay. |
| `decision-2026-12-05-mailbox-reads-signed-by-node-key` | Every read is signed by the receiver's node key; ExeMem serves a mailbox only to its owner. |

No open decisions remain. Implementation is not approved by this document.

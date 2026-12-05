# Encrypted bulletin board, direct peer relays and simpler invitations

Date: 2026-12-05. Status: **review draft; not implemented**.
This design makes the ExeMem encrypted bulletin board its own project, with one
client library and one discovery path. Gossip replication and People invitations
both use it. Invitations then travel **directly between nodes** over the peer
transport, so they no longer need an ExeMem store-and-forward mailbox.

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
  (send / receive / ack mailbox). Section 9 states what this design does with it.

## 1. Summary

| Piece | Today (all unimplemented) | This design |
| --- | --- | --- |
| Discovery | Two paths: gossip `RegisterContact`/`DiscoverContacts` with plaintext signed contacts and an ExeMem lease, plus the separate bulletin contract. | One path: the bulletin board. The gossip control operations and `ContactLease` are removed. `ContactBody` moves into the bulletin card. |
| Board permissions | Database read grant only. | Two board kinds: **database** (read grant) and **rendezvous** (a read capability derived from an invitation token). |
| Peer transport | libp2p QUIC with NAT traversal and "bounded encrypted circuit forwarding", not specified further. | A fixed four-step dial ladder: direct, hole punch, peer relay, ExeMem rendezvous relay. Every relay is transient and stores nothing. |
| Invitations | Join request and acceptance travel through an ExeMem mailbox with send, receive, ack, retention, dedup markers and message billing. | The publisher posts a rendezvous card. The recipient dials the publisher node and sends Join over the peer session. Acceptance comes back on that session, or on a later reconnect. **No mailbox.** |

The key observation: Tom decided that the publisher device must be online to
grant (2026-12-04). A mailbox only helps when the receiver is offline. The
publisher is the receiver of Join, and it must be online to act on it. So the
recipient can wait for the publisher's card, then talk to it directly. The
mailbox adds storage, acks, dedup and billing and buys nothing for invitations.

## 2. Goals and non-goals

Goals:

1. One reusable bulletin project: service, contract, client library and card
   format, with no app-specific logic in ExeMem.
2. One discovery path for every LastDB use (gossip now, invitations now).
3. Node-to-node delivery for small control messages, with relays that carry
   only end-to-end encrypted bytes and store nothing.
4. A shorter invitation implementation: fewer message formats, no mailbox, no
   new ExeMem state per message.
5. ExeMem never learns an invitation token, a database read key or plaintext.

Non-goals:

- Delivery to an offline receiver. Nothing in this design stores a message for
  later. If a future app needs that, it is a separate decision (section 9).
- A general chat or messaging product.
- Bulk data over relays. Mutation logs still come from R2 and file blobs from B2.
- Multi-device invitation failover, automatic app install and link opening.
  These stay deferred, as in the publisher-online design.
- Any change to grants, the signed log, admission or record rules.

## 3. The project

The bulletin board is one project with four parts. Gossip and People are
consumers; they do not reach into its storage or its envelope format.

| Part | Home | Owns |
| --- | --- | --- |
| Wire contract | `contracts/exemem_cloud_api/src/bulletin.rs` | Routes, DTOs, limits, error codes. The OpenAPI snapshot gate applies. |
| Card contract | new `contracts/bulletin_card` crate | Envelope header, card body types, key derivation labels, signing domains and checks. Pure Rust, no I/O. |
| ExeMem service | `exemem-infra` handler + one DynamoDB table | Authentication, board policy, payment check on Put, revision fences, read-time expiry, rate and size limits. It never parses a card. |
| Client library | new `lastdb_node` module `bulletin` | Seal / open cards, the post-and-renew loop, local revision fences, polling with backoff, verified-card cache. Used by gossip and People through one API. |

Rules that hold for the whole project:

- **ExeMem sees routing metadata only:** account, board id, epoch, slot,
  revision, expiry, envelope size and request timing. It never sees addresses,
  node keys, invitation ids or app payloads.
- **A card grants nothing.** It says "this node is reachable here until T".
  Every data disclosure still uses the sender's own grant check.
- **One card per slot, replaced in place.** No history and no append log.
- **Short life.** The 120-second maximum lifetime and 60-second renewal from
  the contract stay. A node that stops renewing disappears within two minutes.

## 4. Board kinds

The contract in PR 2246 has a board scope (`board_id`, `epoch`) but no way to
create a board or state who may read it. This design adds exactly one creation
route and two board kinds.

| Kind | Board id | Who can Put (always also paid) | Who can Get/List | Slots |
| --- | --- | --- | --- | --- |
| `database` | `SHA-256("lastdb-bulletin-db-v1" ‖ 0x00 ‖ database_id)`, epoch = the database transport epoch | Owner, or a holder of a current `read` grant or stronger (gossip `AuthorizationProof`) | Owner or current read grant; the normal `any read` rule applies | One per (node key, device), allocated on first Put |
| `rendezvous` | Derived from the invitation token (section 6) | Only the account that opened the board | Any authenticated ExeMem account that presents the read capability | Exactly one: `publisher` |

Rendezvous boards have no List. A reader must name the one slot with Get.
Rendezvous boards also carry a hard board expiry (the invitation's claim
window, at most 7 days). After it, the service refuses every Put and Get.

### Contract additions

These extend the PR 2246 types. They do not change the four existing routes.

| Change | Detail |
| --- | --- |
| `POST /bulletin/v1/open` | Request: `board_id`, `epoch`, `kind`. For `database`: `database_id` and an `AuthorizationProof` or owner proof. For `rendezvous`: `read_verifier` (32-byte SHA-256 of the read capability) and `board_expires_at_ms`. Response: board metadata. Idempotent for an identical request. Requires a paid account, like Put. |
| `read_capability` on Get | Optional base64 32 bytes. Required for `rendezvous` boards; the service compares `SHA-256(read_capability)` to the stored verifier in constant time. Refused on `database` boards. |
| List on `rendezvous` | Refused with `unauthorized`. |
| Error `board_expired` | Board expiry passed. Clients show the invitation as expired. |

`database` boards could open implicitly on first Put. An explicit open is still
simpler to reason about: one place checks the proof, and Put only checks the
caller's slot and payment.

## 5. Cards

### Envelope

Every card uses one envelope, `BulletinEnvelopeV1`:

```
header  = { version: 1, board_id, epoch, slot, revision, expires_at_ms, card_type }
ad      = UTF8("lastdb-bulletin-envelope-v1") || 0x00 || JCS(header)
inner   = Signed<CardBody>          // existing Signed<T> from contracts/gossip_protocol
cipher  = AEAD(card_key, nonce, JCS(inner), ad)    // existing AES-256-GCM helper
wire    = header || nonce || cipher                // base64 in BulletinPutRequest.envelope
```

- `revision` is `expected_revision + 1`. The writer knows it before the Put, so
  the signature and the AEAD both bind it. An old card can never be replayed
  into a newer revision.
- `expires_at_ms` in the header equals the Put request's `expires_at_ms`.
  Readers refuse a card whose header and service metadata disagree.
- The inner signature uses the existing `Signed<T>` statement format and the
  node key. The reader checks that the node key is one it expects (section 6
  for invitations, the database grant set for gossip).
- No new cryptographic primitive. AEAD is the AES-256-GCM helper LastDB already
  uses; signatures are the existing strict Ed25519 statements.

### Card keys

| Board kind | `card_key` |
| --- | --- |
| `database` | `HKDF-SHA256(database_read_key, salt = board_id, info = "lastdb-bulletin-card-v1" ‖ epoch)` |
| `rendezvous` | `HKDF-SHA256(invite_token, salt = board_id, info = "lastdb-invite-card-v1")` |

A member whose grant ended still knows the old database read key. The service
refuses that member's Get and List, so this is the same protection the rest of
the gossip design already relies on: ExeMem enforces current access; the
encryption protects against ExeMem itself. No key rotation is introduced.

### Card body: `PeerContactV1`

One card type serves both uses. It is the existing gossip `ContactBody` with
the database `Scope` removed, because the envelope header and board already
bind the scope.

| Field | Meaning |
| --- | --- |
| `node_key` | Node signing the card and later authenticating the peer session. |
| `device_id` | Physical device. |
| `session_id` | Fresh per daemon start. A reader drops cached cards with an older session for the same device. |
| `transport_key_hash` | SHA-256 of the libp2p transport public key. The session must present this key. |
| `addresses` | Sorted direct multiaddresses, at most 8. |
| `relay_addresses` | Sorted relayed multiaddresses (`…/p2p-circuit`), at most 4. |
| `offers_peer_relay` | This node accepts limited relay circuits for peers of the same board (section 7). |
| `invite_id` | Present only on a rendezvous card; must equal the id in the signed invitation. |
| `not_after_ms` | Equals the header expiry. |

Changes to the gossip contract (contract-only, nothing deployed):

- Remove `ControlOperation::RegisterContact`, `ControlOperation::DiscoverContacts`,
  `ControlResult::ContactsDiscovered`, `ContactLease`, `RegisteredContact` and
  `DiscoveryPage`.
- Move `ContactBody` to `contracts/bulletin_card` as `PeerContactV1`.
- `gossip-replication.md` section 5 points to this document for discovery.

This follows the "one source of truth" rule: discovery is owned by the bulletin
project only.

## 6. Invitation flow

The publisher-online design stays in force for everything that matters:
one creating device decides, durable single binding, ordinary signed grant,
publication before acceptance, never reopen, cancel before binding, keep secrets
local. This section replaces only its transport (the two sealed mailbox
messages and the ExeMem mailbox).

### Keys from the link

The link fragment already carries a fresh 256-bit token `T` and the
publisher-signed invite. Both sides derive, with HKDF-SHA256 and fixed labels:

| Value | Label | Who sees it |
| --- | --- | --- |
| `board_id` | `lastdb-invite-board-v1` | ExeMem (it is the key) |
| `read_capability` | `lastdb-invite-read-v1` | ExeMem, when the recipient reads |
| `read_verifier` = SHA-256(`read_capability`) | — | ExeMem, stored at open |
| `card_key` | `lastdb-invite-card-v1` | Link holders only |

ExeMem cannot derive `T` or `card_key` from any of these. The token verifier the
publisher stores locally is unchanged, and `T` itself still travels only inside
the encrypted peer session.

The signed invite gains two fields: `publisher_transport_key_hash` and
`rendezvous: true`. The invite still names the publisher node key, the creating
device, database, role and expiry, so the recipient pins the publisher's
identity from the link alone.

### Steps

```
Publisher daemon                ExeMem bulletin              Recipient daemon
----------------                ---------------              ----------------
create invite (local record)
open rendezvous board  ───────▶ store read_verifier,
                                board expiry
put PeerContactV1     ───────▶ slot "publisher", rev 1
 (renew every 60 s while
  online and unbound)
                                                              paste link, press Join
                                          ◀─────── get slot "publisher" + read_capability
                                card (or none) ───────▶
                                                              no card → "Waiting for publisher",
                                                              poll with backoff
                                                              card → open, verify signature
                                                              against node key in the link
          ◀═════════ peer session (direct / hole punch / relay), keys pinned ═════════▶
          ◀───────── JoinRequest {invite_id, T, request_id, signed contact} ─────────
validate, bind once, sign grant,
publish grant (signed-log path)
          ────────── JoinAccepted {grant ref, join material}, signed ───────────────▶
delete rendezvous slot ───────▶ fence advanced, deleted=true
                                                              verify, attach database,
                                                              fetch logs from R2
```

1. **Create.** People `create_invite` saves the private record as today, then
   the daemon worker opens the rendezvous board and Puts the first card. The
   app shows **Invite ready** only after the first Put succeeds. If the account
   is not paid, Put returns `PAID_ACCOUNT_REQUIRED` and the app says so.
2. **Advertise.** While the invite is unbound, unexpired and uncancelled, and
   the daemon runs, the worker renews the card every 60 seconds with jitter.
   The People window can be closed.
3. **Find.** The recipient daemon Gets the one slot. Results:
   - live card: continue;
   - no card, `deleted = false`: show **Waiting for publisher**; poll at 15 s,
     then back off to 2 min, until the invite expires;
   - `deleted = true`: show **This invite was already used or cancelled**;
   - `board_expired`: show **This invite expired**.
4. **Verify the card.** Open with `card_key`. Check the header against the
   service metadata, the inner signature against the node key from the signed
   invite, `invite_id`, and `transport_key_hash` against the invite. Any
   mismatch: refuse and keep waiting. A forged card from ExeMem cannot pass,
   because ExeMem does not have `card_key` or the publisher's signing key.
5. **Connect.** Use the dial ladder in section 7. The session must
   authenticate the transport key in the card, and both ends sign the existing
   gossip `PeerBinding` with fresh challenges.
6. **Join.** Send `JoinRequest` on the invitation protocol stream
   `/lastdb/invite/1`. Contents are unchanged from the publisher-online design:
   invite hash, `T`, stable `request_id`, recipient's signed contact; the
   recipient signs the body. The separate seal-to-publisher-key layer is
   removed: the session is already end-to-end encrypted to the transport key
   that the signed invite pins.
7. **Decide.** The publisher worker applies every existing rule: exact saved
   invite, token, recipient signature and contact, expiry, atomic single
   binding, the fixed grant operation id with its idempotency marker, and
   publication of the grant before acceptance.
8. **Accept.** The publisher sends `JoinAccepted`, signed by the publisher, on
   the same session. If the session dropped, the recipient reconnects (the card
   stays up until step 9) and sends `JoinStatus {invite_id, request_id}` signed
   by the same recipient key. The publisher returns the saved acceptance. This
   is the whole recovery protocol: the publisher already keeps the acceptance
   for recipient-authenticated recovery.
9. **Retire the card.** The card stays up after binding until the bound
   recipient confirms receipt with a signed `JoinReceived`, or until the
   invitation's claim window ends. Then the worker Deletes the slot and later
   link holders see `deleted = true`. The card cannot retire earlier: a
   recipient that missed the acceptance has no grant proof yet, so it cannot
   use the database board, and the rendezvous card is its only way back to the
   publisher. While bound, the publisher answers `JoinStatus` only for the bound
   recipient and `AlreadyUsed` for everyone else.
10. **Cancel.** Cancellation is saved locally first, then the slot is Deleted.
    While the publisher device is offline, cancellation stays pending, as today.

Other recipients who connect after binding get `AlreadyUsed` on the session;
they never cause a second grant.

### What the publisher-online design no longer needs

- The ExeMem mailbox for Join and Acceptance (send, receive, ack, queue
  allocation, ack handles, dedup markers, 24-hour retention, per-message billing).
- The recipient's temporary reply address and its signed send permission.
- Sealing Join to the publisher key and sealing Acceptance to the recipient key.
  Both bodies stay signed; the session supplies confidentiality.
- Encoding the publisher's mailbox route and request-delivery permission in the link.

### What it adds

- One rendezvous board per invite: one open, a Put every 60 s while the
  publisher is online and the card is up (at most the claim window, 24 hours
  by default), one Delete.
- Two tiny messages (`JoinStatus`, `JoinReceived`) on the same stream.
- A dependency on the peer transport. This is the main cost: invitations cannot
  ship before section 7 exists. Gossip needs that transport anyway.

## 7. Direct node-to-node transport and relays

Peers use libp2p with QUIC, Noise-authenticated transport keys bound to the
LastDB node key through `PeerBinding`, AutoNAT to learn reachability, DCUtR hole
punching and circuit relay v2. libp2p is a new dependency for LastDB; the gossip
design already chose it.

### Dial ladder

A node tries these in order and stops at the first session that authenticates
the expected transport key:

1. **Direct.** Dial every address in the card in parallel (happy eyeballs, 3 s).
2. **Hole punch.** Dial a relayed address, then upgrade with DCUtR. On success
   the relay circuit closes and the session is direct.
3. **Peer relay.** Use a relayed address through another LastDB node that set
   `offers_peer_relay`. Only nodes that AutoNAT reports as publicly reachable
   set it, and only when the owner allows it (default on for always-on
   desktops, off on battery).
4. **ExeMem rendezvous relay.** Use a relayed address through ExeMem's relay
   service. It is the fallback when both peers are behind NATs that defeat hole
   punching and no peer relay exists. A new invitation recipient has no peers
   yet, so this step matters most for invitations.

### Relay rules

All relays, peer or ExeMem, follow the same rules:

- **Transient.** A circuit lives at most 2 minutes and carries at most 256 KiB
  in each direction (the libp2p "limited" circuit). That is enough for DCUtR,
  for Join / JoinAccepted / JoinStatus and for gossip hints, and too small for
  log files. Bulk bytes come from R2 and B2.
- **Nothing stored.** A relay forwards bytes in memory and keeps no messages.
- **End-to-end encrypted.** The relay sees peer ids, timing and byte counts.
  It cannot read or change the session.
- **Reservations are authenticated.** A node reserves a slot on the ExeMem relay
  with its ExeMem account token; the relay enforces per-account reservation and
  circuit limits. A peer relay accepts reservations only from nodes whose card
  it has verified on a board it can read, so it relays only for peers that
  already share a database with it.
- **No authority.** A relay grants no access. Grant checks happen at the two
  endpoints, exactly as for a direct session.

The ExeMem relay is a small stateless libp2p relay service. It is not a
mailbox: if the receiver is gone, the circuit fails and the sender retries
later through the board. It needs its own operational checks (section 12).

## 8. Gossip discovery on the database board

The gossip design's discovery section maps onto the board without changing its
policy numbers:

- On attach, a node with a current read grant or ownership Gets or opens the
  database board for (database, transport epoch).
- A paid node Puts its `PeerContactV1` and renews it every 60 s with jitter.
- Every node Lists the board at most 16 cards per page, follows continuation
  cursors, verifies each card, caches the verified ones and exchanges them with
  peers (cards are signed, so a cached card is as good as a fresh List until
  its expiry).
- Keep six active peers per database. Refresh discovery and rotate a random
  peer periodically to heal split groups.
- Every hint, head page, file chunk and forward still goes through
  `authorize_recipient`. A card on the board or an open session extends nothing.

**Unpaid members.** Posting needs a paid account. An unpaid member can still
read the board and dial out to paid peers, so it gossips as a dial-out-only
node. It cannot be found by others, and two unpaid members cannot find each
other through the board. R2 catch-up still works for them.

## 9. What happens to the message relay design

The org-brain mailbox design (`design-exemem-encrypted-message-relay-20261204`)
was written for invitations. With this design, invitations do not use it.
Recommendation: mark it **parked** — not withdrawn — with a pointer here. Pick
it up again only for an app that truly needs delivery to an offline receiver.
Its envelope and permission ideas remain a good starting point then.

Nothing in this design depends on it, and no ExeMem mailbox is built.

## 10. Security and privacy

| Party | Learns | Cannot |
| --- | --- | --- |
| ExeMem bulletin | Accounts, board ids, slots, revisions, expiries, sizes, timing; which account opened a rendezvous board and which accounts read it. | Read cards, learn tokens, forge a card a reader accepts, grant access, choose the invitation winner. |
| ExeMem relay | Peer ids, IPs, circuit timing and byte counts. | Read or change sessions. |
| Peer relay | Same as the ExeMem relay, for its own peers. | Same. |
| Link holder | That the invite exists, the publisher's addresses while it is online. | Get a grant without the publisher's decision. A second holder gets `AlreadyUsed`. |
| Former member | Old card key. | Read the board: the service checks current grants. |

Threats and answers:

- **Leaked link.** Same as today: the first valid Join binds; the publisher shows
  who joined; cancel before binding. Rendezvous also exposes the publisher's
  addresses to a link holder for the claim window. The publisher can choose to
  advertise only relay addresses on rendezvous cards (option `relay_only`,
  default on) so the link never reveals its home IP.
- **ExeMem replays an old card.** Revision and expiry are inside the AEAD and
  the signature; readers refuse a header that disagrees with service metadata
  or an expired card.
- **ExeMem hides the card.** The recipient keeps waiting. This is a denial of
  service, which ExeMem can always do; it gains no access.
- **Relay drops or delays bytes.** The session fails and retries; message ids
  are stable, and every operation is idempotent at the publisher.
- **Spam on rendezvous Get.** Reads need ExeMem authentication and the read
  capability; rate limits apply per account and per board.

## 11. Limits

| Limit | Value | Source |
| --- | --- | --- |
| Envelope size | 32 KiB encoded | PR 2246 |
| Card lifetime / renewal | 120 s / 60 s with jitter | PR 2246, gossip design |
| List page | 16 items, 256 KiB | PR 2246 |
| Rendezvous board life | invite claim window, ≤ 7 days | new |
| Rendezvous poll | 15 s, backing off to 2 min | new |
| Card retirement after binding | on `JoinReceived`, else at claim-window end | new |
| Relay circuit | 2 min, 256 KiB per direction | new |
| Active peers per database | 6 | gossip design |
| Invitation messages | 64 KiB each | message relay design |

All "new" values are starting points, to be confirmed by CI product operations.

## 12. Delivery stages

Each stage ends with a live proof on DEV, using CI product operations with
synthetic data. Tests stay retired. LastDB builds run in CI only.

| Stage | Work | Proof |
| --- | --- | --- |
| 1. Contracts | `contracts/bulletin_card` crate; `open` route, `read_capability`, `board_expired` in `exemem_cloud_api`; remove the gossip discovery operations; OpenAPI snapshot. | CI compile, snapshot gate, review. |
| 2. Bulletin service | ExeMem handler, DynamoDB table and adapter, payment check, fences, read-time expiry, limits. Update `config/unified-failure-review.toml` for the new handler and table. | DEV: open both kinds, Put / renew / Get / List / Delete; unpaid Put refused; wrong capability refused; expired card hidden; stale revision refused. |
| 3. Client library | `lastdb_node::bulletin`: seal / open, renew loop, fences, polling, cache. | DEV: two synthetic nodes see each other's cards within one renewal period and lose them within 120 s of a stop. |
| 4. Peer transport | libp2p QUIC, `PeerBinding`, dial ladder, peer relay, ExeMem relay service. Add relay health checks to the failure review file. | DEV: two nodes behind separate NATs connect by each ladder step, forced one at a time. |
| 5. Invitations | People `create_invite` / `join` / `status` / `cancel` on rendezvous; `/lastdb/invite/1` stream. | DEV: join; publisher offline then online; two recipients race; session drop before acceptance; cancel; expiry. One recipient, one grant, usable canvas. |
| 6. Gossip discovery | Gossip uses the database board and the peer transport. | Part of the gossip implementation proof. |

Stages 2–3 and 4 can run in parallel. Stage 5 needs 3 and 4.

## 13. Decisions for Tom

1. **Paid publisher for invitations.** With paid posting, only a paid account can
   create an invitation (the rendezvous card is a Put). Accept this, or allow
   rendezvous Puts on a free account with a small per-account cap?
2. **ExeMem relay.** Running ExeMem's own transient relay service is needed so
   invitations work between two hard-NAT devices. Approve it as part of this
   project?
3. **Park the mailbox.** Park `design-exemem-encrypted-message-relay-20261204`
   instead of building it for invitations?
4. **Remove gossip discovery operations.** Remove the unimplemented
   `RegisterContact` / `DiscoverContacts` path so the bulletin board is the only
   discovery path?

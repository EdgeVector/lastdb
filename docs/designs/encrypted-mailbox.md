# Encrypted mailbox

Date: 2026-12-05. Status: **approved for implementation by Tom on 2026-12-05**.
On 2026-12-06 Tom fixed the addresses, capped invites at 24 hours, and made an invite the owner's install command rather than a mailbox note.

A small messaging service on R2. A sender puts one sealed object at a fixed
secret address; anything that knows the address fetches it with a plain
public GET. ExeMem only hands out upload links to paid accounts. It is not in
the read path, readers need no account, and nothing can list or guess
addresses.

The service is deliberately minimal: an address, a sealed object, a lifetime,
one upload route and one public read. Everything that uses it is an addendum:

- [Addendum A](#addendum-a-first-contact-invitations): first contact, so a
  database owner can invite a new node. The invite is not a mailbox note.
- [Addendum B](#addendum-b-address-changes-for-gossip): address changes, so
  gossip peers can find each other after an IP moves.
- [Addendum C](#addendum-c-deliver-any-data-to-any-endpoint): Deliver, so a
  node can publish any data for any endpoint (a website, a dashboard) to read.
- [Addendum D](#addendum-d-member-lists-not-part-of-this-design): member lists,
  left to apps.

Tom approved this design for implementation on 2026-12-05, in the stages of
[section 8](#8-delivery-stages). Merging this document changes no running
service. Each stage ships through its own PR, with the normal checks and
deployment gates.

Replaces: the board model of [Bulletin cloud contract v1](encrypted-bulletin-cloud-contract-v1.md)
and [`contracts/exemem_cloud_api/src/bulletin.rs`](../../contracts/exemem_cloud_api/src/bulletin.rs)
(PR 2246, contract only, not deployed); the link, Join request and mailbox of
[Publisher-online invitations](publisher-online-invites.md); and the org-brain
design `design-exemem-encrypted-message-relay-20261204`. Used by:
[R2 gossip replication](gossip-replication.md) and the
[gossip protocol 1.1 contract](gossip-protocol-v1.md), through Addendum B.

## 1. Words

| Word | Meaning |
| --- | --- |
| **node keys** | A node's existing Ed25519 signing key and X25519 encryption key, from its People contact. No new keys. |
| **secret** | 32 random bytes. For a mailbox, a node makes one per contact and gives it only to that contact. For Deliver, a publisher makes one per link. |
| **address** | The SHA-256 name of one object for one secret (section 2). It does not change with the day. |
| **object** | What lives at an address: one sealed, signed envelope written by one sender. |
| **note** | One item inside a mailbox object. The note type in this design is a contact card. An invite is not a note. |
| **sender** | The paid ExeMem account that uploads an object. |
| **receiver** | Whoever can open the object: the node that made the mailbox secret, or anyone holding a Deliver link. |

## 2. Addresses

```
mailbox address = SHA-256("lastdb-mailbox-v3"  ‖ 0x00 ‖ receiver_ed25519_public_key  ‖ secret)
deliver address = SHA-256("lastdb-deliver-v3"  ‖ 0x00 ‖ publisher_ed25519_public_key ‖ secret)
```

Keys and secrets are 32 raw bytes each. There is no date. The two domain
strings differ, so a mailbox address and a deliver address cannot collide.
The object lives in one R2 bucket at `m/<hex address>` or `d/<hex address>`.

The receiver mints the per-contact secret, 32 random bytes, and sends it to
that one contact: during the invite handshake (Addendum A), or in a contact
link. The address is the receiver's
designation for that contact. It is derived from the receiver's key and is
never the raw key, so only that sender and that receiver can tell whose
mailbox it is.

- **Knowing the address is the permission.** Nobody can compute an address
  without the secret, a 256-bit name cannot be guessed, and the bucket allows no
  listing. Whoever has the address may read the object. Its contents are sealed,
  so a reader without the key sees only ciphertext.
- **One sender per address.** A mailbox secret is given to one contact, and a
  Deliver secret belongs to one publisher, so each address has exactly one
  writer and is exactly one object. A read is one GET, never a listing.
- **The address is fixed for a secret.** The sender uploads again only when
  the bundle changes, at the same key. A re-upload overwrites that key.
- **Revoking a contact** means minting a new secret, so the address changes.
  The receiver stops reading the old address. Deliver revocation also mints a
  new link key, which the design already required. Nobody else is told.

## 3. Objects

```
mailbox object = header ‖ seal(receiver_x25519, JCS(Signed<Bundle>),      associated_data = JCS(header))
deliver object = header ‖ AES-256-GCM(link_key, JCS(Signed<DeliverBody>), associated_data = JCS(header))
header         = { version: 1, kind: "mailbox" | "deliver", address, issued_at_ms }
Bundle         = { notes: [ { note_type, slot, expires_at_ms, body } ] }
```

- `Signed<T>` uses the sender's node key; `seal` and AES-256-GCM are the
  existing primitives. No new cryptography.
- **A mailbox object is a bundle.** One sender writes one object per receiver,
  so it holds all of that sender's current notes to that receiver: a
  contact card. To add, change or drop a note, the
  sender rewrites the whole bundle; it keeps its own copy locally. A sender
  with no live note for a receiver uploads nothing, so an idle contact costs
  nothing.
- The receiver accepts an object only if it opens, the signature verifies, the
  signer is the contact that holds this secret (or a contact link's secret is
  still unclaimed), and the header matches the address it was read from. It ignores notes past their
  `expires_at_ms`, and any object whose `issued_at_ms` is older than one it
  already accepted at that address, so a stale copy can never win.
- The mailbox note type is `contact_card` (Addendum B). An invite is an
  `InviteToken` (Addendum A), not a note. Deliver objects are described in
  Addendum C.

## 4. The service

### Write: one ExeMem route

| Route | Request | Response | Who may call |
| --- | --- | --- | --- |
| `POST /mailbox/v1/upload` | `kind`, `address`, `size`, `sha256` | A presigned R2 PUT URL for that one key, valid 5 minutes, bound to the size and checksum | An authenticated account that is **currently paid**. |

ExeMem checks the payment, the size cap for the kind, a per-account rate limit
and the account's cloud storage quota (below), then signs the URL. The client uploads
straight to R2; a new upload to the same address overwrites the object.

### Storage counts against the sender

Every object counts toward the cloud storage of the account that uploaded it,
on the same counter and the same quota as its backups (1 TB on the $10 plan).
The reader is never charged.

This reuses ExeMem's existing storage charging (exemem-infra
`docs/cloud-byte-service-v2.md`, "Storage charging rule"): the counter is
`storage_used_bytes` on the account's row in `ExememBilling-{dev,prod}` (key
`user_hash`), checked against `storage_quota_bytes`. A charge is an `ADD` under
the quota condition, and every release subtracts exactly what was charged, in
the same DynamoDB transaction that deletes the charged item. Mailbox and Deliver
objects become one more row of that rule. There is no second way of counting
storage.

**ExeMem decides when the charge ends; R2's deletion does not.** R2 lifecycle
deletion runs in the background, some time after the age is reached, and the
design does not depend on hearing about it.

- **Charge record.** One DynamoDB item per address (key: the address), with an
  alternate key on the end hour: the account (`user_hash`), the size (the size bound into the
  presigned URL, so the client cannot upload more than it is charged for), the
  end time (the signing time plus the lifecycle period: 2 days for `m/`, 8 days
  for `d/`), and the end hour.
- **Upload.** When ExeMem signs the upload, one transaction writes the charge
  record and does `ADD storage_used_bytes :size` with the same quota condition
  as `blob/put` and `log/append`
  (`attribute_not_exists(storage_used_bytes) OR storage_used_bytes <= :max_before`,
  `:max_before = quota - size`). Over quota answers the existing HTTP 429
  `rate_limited` / `quota.bytes`, and nothing is charged.
- **Overwrite.** A new upload to an address that already has a charge record is
  one transaction: delete the old record (conditional on it being exactly the
  record read), subtract its size from its account, write the new record, and
  add the new size to the uploading account under the quota condition. The
  clock restarts. R2's lifecycle age also restarts on a new upload, so the two
  stay in step.
- **Release.** An hourly scheduled job reads the charge records whose end hour
  has passed, by the end-hour key (a keyed read, no scan). For each one, one
  transaction deletes the record, conditional on it still existing unchanged,
  and subtracts its size. A record that was already released or overwritten
  fails the condition and nothing is subtracted, so each charge is released
  exactly once. The job stores the last hour it finished and reads every hour
  from there to now, so a missed run is caught up by the next one.
- **Conflicts.** A lost condition on the billing row is retried like the other
  charging routes (`provider.dynamo.conflict`).

Edge cases:

- **Release lag.** An account pays for an object up to one hour past its end
  time. R2 may also keep the object up to about a day longer; ExeMem absorbs
  that, a fraction of a cent.
- **Signed but never uploaded.** The account is charged for up to the lifecycle
  period for bytes that never arrived. That is conservative and small. An R2
  "object created" notice could switch the charge on exactly; it is left out at
  first.
- **An expired note** (past its signed `expires_at_ms`) still counts until the
  charge is released, because it still occupies R2 until then.

### Read: a public GET

```
GET https://mailbox.<exemem domain>/m/<hex address>     → the object, or 404
GET https://mailbox.<exemem domain>/d/<hex address>     → the object, or 404
```

- The bucket is served on a custom domain with public read and **no listing**.
  No account, no ExeMem call. A missing object and an empty mailbox are the same
  404.
- CORS allows GET from any origin, so a web page can read it (Addendum C).
- A Cloudflare cache rule keeps objects and 404s at the edge for 30 seconds.
  That bounds what a busy or abusive reader can cost; cached reads are free. A
  rate limit per IP covers the rest.

### Expiry

R2 lifecycle rules delete objects by age since their last upload: `m/` after 2
days, `d/` after 8 days. A re-upload overwrites the same key and restarts that
age. The charge for an upload ends at that upload's time plus the lifecycle
for its prefix. An overwrite already replaces the previous charge.

What readers go by is the signed `expires_at_ms` on each mailbox note. Every
mailbox note is capped at 24 hours after the object's `issued_at_ms`, which is
inside the 2-day `m/` lifecycle, so the sender does not refresh an unchanged
bundle. The sender uploads only when the bundle changes. When nothing is live
it uploads nothing, and lifecycle deletes the object. A missing object and an
expired note are both empty to the reader: a 404 is an empty mailbox.

A deliver object names no expiry of its own. It stays until the 8-day `d/`
lifecycle after its last upload, which is the upload that wrote the current
bytes. That bound is longer than any deliver expiry because there is no
shorter one, and nothing in a deliver object outlives the lifecycle. The
publisher does not refresh an unchanged object. A reader who finds a 404 treats
the link as empty.

### Reading a mailbox

**There is no regular check.** A node reads a mailbox only when something tells
it a note may be there:

| Trigger | What it reads |
| --- | --- |
| The daemon starts, or People or VectorPlace opens | Every mailbox once, so a contact card from an existing contact shows up when the person next looks. |
| A connection to a contact fails (Addendum B) | That contact's mailbox, for a new card: after 1, 5 and 15 minutes, then hourly, until it connects or finds a new card. |

A read is one GET of that address. A Deliver viewer polls only while it is
showing the data (Addendum C).

## 5. Security and privacy

| Party | Learns | Cannot |
| --- | --- | --- |
| ExeMem (and Cloudflare) | Which paid account asked to upload to which address, object sizes, times, and the IP addresses that read each address. Because it sees the uploading account, ExeMem can link that account to a fixed address over time. No reader accounts: reads are anonymous. | Open objects, forge an object a receiver accepts, compute any address, or list the bucket. |
| Someone with the receiver's public key | Nothing. | Find, read or write any of its addresses. |
| The contact holding a mailbox secret | The object it wrote there itself. | Open anything else, or find the receiver's other addresses. |
| Someone a contact leaks a secret to | That an object exists there, and its size. | Open it. It could overwrite it with a paid account, but the receiver drops anything not signed by its contact; the real sender's next upload restores it. |
| Someone who intercepts an invite token | The owner's signed contact, how to reach that node, the database identity, the role, and the single-use invite secret. The token is a bearer secret. | Read a mailbox, upload, or sign a grant. The first node to redeem the token gets the grant. A later attempt is rejected. The secret is not a command argument, so it is not sitting in shell history or the process list. |
| Someone who intercepts an unclaimed contact link | The receiver's contact (name and keys) and that mailbox secret. | Read anything. With a paid account it could put its own note there, shown to the receiver by fingerprint. It cannot claim the secret unless the receiver accepts its note. |
| A removed contact | Nothing new. | Reach the receiver: nobody reads its address any more. |

A fixed address lets anyone who can see bucket traffic link repeated reads
and writes to the same contact pair over time. Daily rotation used to prevent
that. It still never reveals the receiver's key or identity. Tom accepted this
tradeoff.

- **Spam:** only paid accounts get upload links, with per-account rate limits,
  and only to addresses they know. Every object counts against the sender's
  storage quota, so nobody can fill the bucket at ExeMem's expense.
- **Read cost abuse:** every uncached GET is billed to ExeMem. The edge cache and
  the per-IP rate limit bound it.
- **Withheld objects:** ExeMem or Cloudflare could refuse to serve. That is a
  denial of service they can always do; it gains no access.

## 6. Limits and cost

| Limit | Value |
| --- | --- |
| Mailbox object | 64 KiB |
| Deliver object | 10 MiB |
| Note lifetime | at most 24 hours after `issued_at_ms` (the default). Longer is rejected. Inside the 2-day `m/` lifecycle, so an unchanged bundle is not refreshed. |
| Edge cache | 30 s, objects and 404s |
| Mailbox read | only on a trigger: start or app open; back-off after a failed connection. No unclaimed-link poll. |
| Invite token | at most 24 hours after `issued_at_ms` (the default). Longer is rejected. The grant signed at redemption ends no later than the token. |
| Unclaimed contact link | 24 hours. There is no longer setting. |
| Lifecycle | `m/` 2 days, `d/` 8 days, from the last upload. No refresh of an unchanged object. |

Starting values, to be confirmed with CI product operations.

At list prices (R2: $0.36 per million GETs, $4.50 per million uploads, $0.015
per GB-month, free egress; Lambda about $0.30 per million calls):

| Case | GETs per month | Cost per month |
| --- | --- | --- |
| Member with 3 contacts, opens the app 10 times a day | 0.001 M | under $0.01 |
| Owner with 1,000 members, opens the app 10 times a day | 0.3 M | about $0.11 |
| Deliver viewer, open 8 hours a day, refreshing every 60 s | at most 0.014 M before the edge cache | at most $0.005 per viewer |

Reads after failed connections add little: they happen only when a connection
fails, and stop once the new card is found. Deliver to a large audience is
the only cost that grows on its own; the 30-second edge cache holds it to about
two uncached reads per minute per object at each Cloudflare location, however
many viewers there are.

Uploads happen when a bundle changes, and cost about $4.80 per million
including the Lambda that signs them. Storage is charged to the sender's quota
(section 4) and is small. One mailbox object is charged for 2 days from its
upload, so an owner writing to 1,000 members holds about 1,000 objects of up
to 64 KiB, under 64 MB, until those charges end. A Deliver link holds one
object of up to 10 MiB, charged for 8 days from its last upload.

Why not DynamoDB: reads would need a Lambda and usually an API Gateway in front
(about $1.36 per million calls), an ExeMem account for every reader, and a
400 KB item cap, and Deliver could not be read by a plain web page. R2 needs
none of that. This supersedes `decision-2026-12-04-dynamodb-discovery-board`.

## 7. Contract changes

| Where | Change |
| --- | --- |
| `contracts/exemem_cloud_api` | Replace `bulletin.rs` with `mailbox.rs`: the upload route, size caps per kind, the existing `quota.bytes` error, the public read URL form. Regenerate the OpenAPI snapshot. |
| new `contracts/encrypted_mailbox` | Address derivation, secrets, contact links, invite tokens, Deliver links, the object envelope, bundle and note body types, signing domains and checks. Pure Rust, no I/O. |
| `contracts/gossip_protocol` | Remove `RegisterContact`, `DiscoverContacts`, `ContactsDiscovered`, `ContactLease`, `RegisteredContact` and `DiscoveryPage`. `ContactBody` moves to the mailbox crate as the `contact_card` body. |

## 8. Delivery stages

Each stage ends with a live proof on DEV, using CI product operations and
synthetic data. Tests stay retired. LastDB builds run in CI only.

| Stage | Work | Proof |
| --- | --- | --- |
| 1. Contracts | Section 7. | CI compile, OpenAPI snapshot gate, review. |
| 2. Service | R2 bucket, public custom domain with listing off, CORS, cache rule, per-IP rate limit, lifecycle rules; the upload Lambda with the payment check, size caps, rate limit, and the charge transaction on `storage_used_bytes`; the hourly release job. Add a "Mailbox/Deliver object" row to the storage charging rule in exemem-infra `docs/cloud-byte-service-v2.md`. Add the bucket, domain, Lambda and release job to `config/unified-failure-review.toml`. | DEV: upload and GET; overwrite; unpaid upload refused; oversized upload refused; a PUT through the link with a different size or content is refused by R2; an upload adds its size to the sender's `storage_used_bytes`; an overwrite moves the bytes between accounts; the release job subtracts them within an hour of the end time, once, even when run twice; an upload over quota is refused with `quota.bytes` and charges nothing; listing the bucket refused; unknown address gives 404; a browser page on another origin can GET; lifecycle removes an old object. |
| 3. Client | `lastdb_node::mailbox`: secrets, addresses, bundles, seal and open, upload, one GET per address, claiming a secret, check schedule. | DEV: two synthetic nodes exchange notes both ways; an object signed by the wrong key is dropped; a removed contact's address is not read. |
| 4. Addendum A | Invitations. | See Addendum A. |
| 5. Addendum B | Address changes. | See Addendum B. |
| 6. Addendum C | Deliver. | See Addendum C. |

## 9. Decisions

All settled on 2026-12-05:

| Decision | Result |
| --- | --- |
| `decision-2026-12-05-mailbox-on-r2` | One object per address in R2; uploads through a presigned URL for paid accounts; public GET, no listing; lifecycle expiry. Supersedes `decision-2026-12-04-dynamodb-discovery-board`. |
| `decision-2026-12-05-per-contact-mailbox-secrets` | One secret per contact; the address is the read permission; reads are not signed; the owner is the only hub; no peer discovery. Supersedes `decision-2026-12-05-mailbox-reads-signed-by-node-key`. |
| `decision-2026-12-05-deliver-any-data-any-endpoint` | Deliver means publishing any sealed data at a fixed address for any endpoint to read (Addendum C). Refines the Deliver row of `decision-2026-11-18-one-share-with-read-and-write-settings-deliver-share-org`. |
| `decision-2026-12-06-fixed-mailbox-addresses` | Addresses are fixed: `lastdb-mailbox-v3` and `lastdb-deliver-v3`, no day. An invite, its grant, and an unclaimed contact link last at most 24 hours. The sender uploads only when the bundle changes. Tom accepted the fixed-address privacy tradeoff. |
| `decision-2026-12-05-bulletin-posting-paid-exemem` | Uploading needs a currently paid account. |
| `decision-2026-12-05-bulletin-sender-pays` | Only the sender pays. Reading needs no account at all. |
| `decision-2026-12-05-mailbox-on-r2` (amended) | Mailbox and Deliver objects count toward the sender's `storage_used_bytes`, charged at signing and released by ExeMem's hourly job at the end time, through the existing storage charging rule. |
| `decision-2026-12-05-mailboxes-belong-to-nodes` | Only nodes have mailboxes. |
| `decision-2026-12-05-mailbox-replaces-message-relay` | This design replaces `design-exemem-encrypted-message-relay-20261204`. Do not build that relay. |
| `decision-2026-12-05-contact-first-invitations` | An invite is the owner's command line, not a mailbox note and not a contact-first step. The command installs LastDB and the app from the official signed release channel and hands the new node an invite token. The new node proves it holds the invite secret, and the owner's node signs the grant for the key that joins (Addendum A). |
| `decision-2026-12-04-publisher-online-invites` | The publisher's device signs the grant (Addendum A). |
| `decision-2026-12-04-gossip-recipient-grants` | A node checks the receiver's grant before it sends anything (Addendum B). A note grants nothing. |

No open decisions remain. Implementation is approved in the stages of section 8.

---

## Addendum A: first contact (invitations)

How a database owner gets a new node into a shared database. The invite does
not go through the mailbox. There is no contact-first step, no invitation
note, no unclaimed-link poll, and no invite re-post. The mailbox stays for
address changes (Addendum B) and Deliver (Addendum C).

### The command

The owner makes the invite. What the owner sends is one command line. That
command installs LastDB and the app from the official signed release channel
only, then hands the new node an invite token.

The token is a bearer secret. The command reads it from stdin or a prompt, so
the secret is not a process argument. It does not land in shell history or in
the process list.

### The invite token

`Signed<InviteToken>`, domain `lastdb-invite-token-v1`. The owner's node key
signs it. The body holds:

| Field | Meaning |
| --- | --- |
| `node_key`, `encryption_key`, `display_name` | The owner's signed contact. |
| `direct_addresses`, `relayed_addresses` | How to reach the owner's node. At least one address. |
| `invite_secret` | A fresh 32-byte secret, single use. |
| `database_id` | The database the grant will name. |
| `role` | The role the owner will grant. |
| `issued_at_ms`, `ends_at_ms` | The token ends at most 24 hours after it was issued. That is the default. A later end is rejected. |

The token does not contain a grant, join material, or a mailbox secret. There
is no node key to sign a grant for until the new node exists.

### Handshake

1. The new node installs from the signed channel, reads the token, and checks
   the owner's signature and the end time.
2. It connects to the owner's node at the token's addresses. The session is
   authenticated against the owner key in the token, so a node impersonating
   the owner cannot harvest a proof. If the owner is offline, it retries with
   backoff until the token ends, then stops.
3. It proves it holds `invite_secret` without sending the secret. The owner
   sends a fresh random 32-byte challenge for this connection. The new node
   replies with SHA-256(`lastdb-invite-proof-v1` ‖ 0x00 ‖ secret ‖ challenge ‖
   joiner_ed25519_pk ‖ owner_ed25519_pk). The owner key in the proof is the
   key in the token. The owner recomputes that value for the joiner key on
   this session. The secret does not travel. A proof from another connection,
   or for another joiner key, does not match.
4. The first node to prove the secret wins. The owner records that node's
   name and key fingerprint and rejects every later attempt for this token.
5. The owner's node signs the ordinary grant only for the joiner key that was
   in the proof, with the token's role and database, ending no later than the
   token. Over that same
   session it returns the join material (the database read key) and the
   owner's per-contact mailbox secret. The new node sends the owner the secret
   for the new node's mailbox, so each can later write address cards to the
   other (Addendum B).
6. The new node attaches the database and catches up from R2. That ends the
   invite.

An invitee has no paid account and cannot upload to the mailbox.

### After the invite

The owner sees who joined, by name and key fingerprint. Removing that node
revokes the grant, by the ordinary membership removal.

### Proof (stage 4)

DEV: a new node with no paid account runs the owner's command, installs from
the signed release channel, and redeems the token; the owner is offline at
first and the new node retries until the owner answers, still inside the
token's end; a second node presenting the same token is rejected; the owner
sees the joiner's name and key fingerprint; removing that node revokes the
grant; the new node attaches the database and catches up from R2; the invitee
cannot upload to the mailbox; a token older than 24 hours is refused.

---

## Addendum B: address changes (for gossip)

How nodes that share a database keep reaching each other when an IP moves.
Gossip (passing mutation-log and snapshot changes) is its own design; it only
needs to know where to connect. This addendum keeps that current, and nothing
more.

![Address change sequence](encrypted-mailbox-discovery.svg)

*FIG. 1 — Bob connects to Alice from the invite; when Alice moves, she puts
her new card in Bob's mailbox and Bob dials the new address.*

### Who talks to whom

The owner of a database is the only hub. The owner and each member hold each
other's mailbox secrets (exchanged on the invite handshake, Addendum A).
**Members never hold each other's secrets and never write to each other.**
There is no peer discovery.

### The `contact_card` note

Body: node key, device id, transport key hash, direct and relayed addresses.
`slot` = device id.

### Steps

1. **First connection.** Bob dials Alice at the addresses in the invite token:
   direct, then a hole punch through a relayed address, then a relay. The
   session presents the transport key the card names, both sides sign the
   gossip `PeerBinding`, and Alice checks Bob's current grant before sending
   anything.
2. **Alice moves** (new network, new IP, restart behind a different NAT).
3. **Alice tells each member.** For each member of each database she owns, her
   node checks the member's current grant, puts her new card in her bundle for
   that member, and uploads it. One upload per member, however many databases
   they share.
4. **Each member reads it** when its connection to Alice's old address fails (or
   at its next start or app open), verifies Alice's signature, and replaces the
   address it holds for her, then dials the new one.

The card's `expires_at_ms` is at most 24 hours after `issued_at_ms`. The
receiver stores a card it has accepted. That local copy is what it dials
later, so the object does not have to stay in R2 after delivery. A receiver
that does not fetch the card before it expires does not see it. A 404 is empty.

A member that moves does the same in the other direction, to the owner only.
The owner reads a member's mailbox only when it cannot reach that member. In
practice the member dials the owner after it moves, which tells the owner its
new address at once.

### Unpaid members

Only paid accounts upload. The owner is paid (it had to be to invite), so every
member always learns the owner's new address. An unpaid member cannot announce
its own move; it dials the owner, and the owner learns its new address from that
connection.

### Proof (stage 5)

DEV: the owner changes address and each member reaches the new one; a member
changes address and the owner reaches it; a member never receives another
member's card. Full sync proof belongs to the gossip implementation.

---

## Addendum C: Deliver (any data to any endpoint)

Deliver publishes any data (a dashboard, notes, a report, a pointer to a
database) so that any endpoint holding the link can read it: a website, a
widget, a phone, another node. There is no contact, no member list and no
reader account.

### The link

```
https://<any viewer>/#d1.<publisher_public_key>.<secret>.<link_key>
```

Everything after `#` stays in the browser; the viewer's web server never sees
it. `link_key` is a fresh 32-byte AES-256-GCM key. Anyone holding the link can
read; that is the point of Deliver.

### Publishing

1. The publisher's node builds a `DeliverBody` (content type, data, optional
   title), signs it, encrypts it with `link_key`, and uploads it to the fixed
   deliver address. ExeMem checks the paid account and the 10 MiB cap.
2. When the data changes, it uploads again to the same address; the new object
   replaces the old. An unchanged object is not uploaded again.

### Reading

1. The endpoint computes the deliver address from the link and GETs
   `d/<address>` once.
2. A 404 means empty. The last upload stays until the 8-day lifecycle, so a
   publisher that is offline for less than that long leaves the last version
   in place. After the lifecycle deletes it, the link is empty.
3. It decrypts with `link_key`, verifies the publisher's signature against the
   key in the link, and checks `issued_at_ms`.
4. To stay current it polls (for example every 60 seconds); the 30-second edge
   cache makes repeated reads by many viewers nearly free.

A browser does all of this with the standard Web Crypto API (SHA-256,
AES-GCM, Ed25519). No backend is needed.

### Revoking

Deliver has no per-reader revocation. The publisher makes a new secret and key,
hands out the new link, and uploads a small signed "revoked" object at the old
link's address, so old-link readers stop at once. That upload overwrites the
same key. The revoked object then lasts until the 8-day lifecycle. Anyone who
already read the data keeps what they read.

### Shared databases

The open-link shared database of
`decision-2026-11-18-one-share-with-read-and-write-settings-deliver-share-org`
is one kind of Deliver: its `DeliverBody` holds the database identity, where its
snapshot and log live in R2, and the read key. A reader follows that pointer.

### Proof (stage 6)

DEV: a node delivers a small dashboard; a static web page on another origin
opens the link and shows it; the publisher updates it and the page shows the
change within about a minute; the publisher goes offline for two days and the
page still shows the last version; after a revoke the old link shows
"revoked" and the new link works.

---

## Addendum D: member lists (not part of this design)

The service gives members no list of the other members. If people want one, an
app can provide it: a member-list app runs in the shared database, each member
writes its own entry, and everyone with access sees it through the normal
shared data. It can be built later with no change to the mailbox.

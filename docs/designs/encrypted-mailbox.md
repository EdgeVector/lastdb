# Encrypted mailbox

Date: 2026-12-05. Status: **approved for implementation by Tom on 2026-12-05; not implemented**.

A small messaging service on R2. A sender puts one sealed object at a secret,
daily-rotating address; anything that knows the address fetches it with a plain
public GET. ExeMem only hands out upload links to paid accounts. It is not in
the read path, readers need no account, and nothing can list or guess
addresses.

The service is deliberately minimal: an address, a sealed object, a lifetime,
one upload route and one public read. Everything that uses it is an addendum:

- [Addendum A](#addendum-a-first-contact-invitations): first contact, so a
  database owner can invite someone.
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
| **address** | The SHA-256 name of one object for one day (section 2). |
| **object** | What lives at an address: one sealed, signed envelope written by one sender. |
| **note** | One item inside a mailbox object, for example an invitation or a contact card. |
| **sender** | The paid ExeMem account that uploads an object. |
| **receiver** | Whoever can open the object: the node that made the mailbox secret, or anyone holding a Deliver link. |

## 2. Addresses

```
mailbox address = SHA-256("lastdb-mailbox-v2"  ‖ 0x00 ‖ receiver_ed25519_public_key  ‖ secret ‖ "YYYY-MM-DD")
deliver address = SHA-256("lastdb-deliver-v1"  ‖ 0x00 ‖ publisher_ed25519_public_key ‖ secret ‖ "YYYY-MM-DD")
```

Keys and secrets are 32 raw bytes each; the date is the UTC day as 10 ASCII
bytes. The object lives in one R2 bucket at `m/<hex address>` or
`d/<hex address>`.

- **Knowing the address is the permission.** Nobody can compute an address
  without the secret, a 256-bit name cannot be guessed, and the bucket allows no
  listing. Whoever has the address may read the object. Its contents are sealed,
  so a reader without the key sees only ciphertext.
- **One sender per address.** A mailbox secret is given to one contact, and a
  Deliver secret belongs to one publisher, so each address has exactly one
  writer and is exactly one object. A read is one GET, never a listing.
- **The address changes daily.** Without the secret, one day's object cannot be
  linked to the next. The sender uploads again under each new day's address.
- **One secret per contact** (mailbox). Removing a contact means deleting its
  secret and no longer reading its address. Nothing is rotated and nobody else
  is told.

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
  so it holds all of that sender's current notes to that receiver: an
  invitation, a contact card, and so on. To add, change or drop a note, the
  sender rewrites the whole bundle; it keeps its own copy locally. A sender
  with no live note for a receiver uploads nothing, so an idle contact costs
  nothing.
- The receiver accepts an object only if it opens, the signature verifies, the
  signer is the contact that holds this secret (or the secret is still
  unclaimed, Addendum A), and the header matches the address it was read from. It ignores notes past their
  `expires_at_ms`, and any object whose `issued_at_ms` is older than one it
  already accepted at that address, so a stale copy can never win.
- Note types are defined by the use cases: `invitation` (Addendum A) and
  `contact_card` (Addendum B). Deliver objects are described in Addendum C.

## 4. The service

### Write: one ExeMem route

| Route | Request | Response | Who may call |
| --- | --- | --- | --- |
| `POST /mailbox/v1/upload` | `kind`, `address`, `size`, `sha256`, optional `content_md5` | A presigned R2 PUT URL for that one key, valid 5 minutes, bound to the size and checksum | An authenticated account that is **currently paid**. |

`content_md5` is optional and absent on existing clients. It is the standard
base64 of the 16-byte MD5, the S3 `Content-MD5` header value. When the client
sends it, the server signs that header on the presigned PUT, so R2 rejects a
mismatched body with HTTP 400 `BadDigest`. SHA-256 stays the content address
and the end-to-end check. The field is a standby fallback for the case where R2
does not enforce `x-amz-checksum-sha256`. Requests that omit it stay valid.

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
days, `d/` after 8 days. That is cleanup only, in whole days. What readers go by
is the signed `expires_at_ms` on each note and the daily address.

### Reading a mailbox

**There is no regular check.** A node reads a mailbox only when something tells
it a note may be there:

| Trigger | What it reads |
| --- | --- |
| The daemon starts, or People or VectorPlace opens | Every mailbox once, so a note from an existing contact (say, an invitation) shows up when the person next looks. |
| A contact link is still unclaimed (Addendum A) | That one mailbox, every 60 seconds while People or VectorPlace is open, so the invitation shows up within a minute. |
| A connection to a contact fails (Addendum B) | That contact's mailbox, for a new address: after 1, 5 and 15 minutes, then hourly, until it connects or finds a new card. |

A read means a GET of today's and yesterday's address for that secret, in
parallel. Within 10 minutes of a UTC midnight it also reads tomorrow's, to
absorb clock skew. A Deliver viewer polls only while it is showing the data
(Addendum C).

## 5. Security and privacy

| Party | Learns | Cannot |
| --- | --- | --- |
| ExeMem (and Cloudflare) | Which paid account asked to upload to which address, object sizes, times, and the IP addresses that read each address. Because it sees the uploading account, ExeMem can tell that one account wrote each day's address; the daily change hides that link from everyone else. No reader accounts: reads are anonymous. | Open objects, forge an object a receiver accepts, compute any address, or list the bucket. |
| Someone with the receiver's public key | Nothing. | Find, read or write any of its addresses. |
| The contact holding a mailbox secret | The object it wrote there itself. | Open anything else, or find the receiver's other addresses. |
| Someone a contact leaks a secret to | That an object exists there, and its size. | Open it. It could overwrite it with a paid account, but the receiver drops anything not signed by its contact; the real sender's next upload restores it. |
| Someone who intercepts an unclaimed contact link | The receiver's contact (name and keys). | Read anything. With a paid account it could put its own note there, shown to the receiver by fingerprint, or overwrite the real one until the real sender uploads again. It cannot claim the secret unless the receiver accepts its note. |
| A removed contact | Nothing new. | Reach the receiver: nobody reads its address any more. |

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
| Note lifetime | at most 24 hours (the sender rewrites daily) |
| Edge cache | 30 s, objects and 404s |
| Mailbox read | only on a trigger: start or app open; 60 s while a contact link is unclaimed and the app is open; back-off after a failed connection |
| Lifecycle | `m/` 2 days, `d/` 8 days |

Starting values, to be confirmed with CI product operations.

At list prices (R2: $0.36 per million GETs, $4.50 per million uploads, $0.015
per GB-month, free egress; Lambda about $0.30 per million calls):

| Case | GETs per month | Cost per month |
| --- | --- | --- |
| Member with 3 contacts, opens the app 10 times a day | 0.002 M | under $0.01 |
| Owner with 1,000 members, opens the app 10 times a day | 0.6 M | about $0.22 |
| Deliver viewer, open 8 hours a day, refreshing every 60 s | at most 0.014 M before the edge cache | at most $0.005 per viewer |

Reads after failed connections add little: they happen only when an address
changed, and stop once the new address is found. Deliver to a large audience is
the only cost that grows on its own; the 30-second edge cache holds it to about
two uncached reads per minute per object at each Cloudflare location, however
many viewers there are.

Uploads are rare (a few per contact per day) and cost about $4.80 per million
including the Lambda that signs them. Storage is charged to the sender's quota
(section 4) and is small. Each day's object is charged for 2 days, so an owner
writing to 1,000 members every day holds at most about 3,000 mailbox objects of
up to 64 KiB, under 200 MB. A Deliver link holds up to 9 daily objects of up to
10 MiB each, under 100 MB.

Why not DynamoDB: reads would need a Lambda and usually an API Gateway in front
(about $1.36 per million calls), an ExeMem account for every reader, and a
400 KB item cap, and Deliver could not be read by a plain web page. R2 needs
none of that. This supersedes `decision-2026-12-04-dynamodb-discovery-board`.

## 7. Contract changes

| Where | Change |
| --- | --- |
| `contracts/exemem_cloud_api` | Replace `bulletin.rs` with `mailbox.rs`: the upload route, size caps per kind, the existing `quota.bytes` error, the public read URL form. Regenerate the OpenAPI snapshot. |
| new `contracts/encrypted_mailbox` | Address derivation, secrets, contact links and Deliver links, the object envelope, bundle and note body types, signing domains and checks. Pure Rust, no I/O. |
| `contracts/gossip_protocol` | Remove `RegisterContact`, `DiscoverContacts`, `ContactsDiscovered`, `ContactLease`, `RegisteredContact` and `DiscoveryPage`. `ContactBody` moves to the mailbox crate as the `contact_card` body. |

## 8. Delivery stages

Each stage ends with a live proof on DEV, using CI product operations and
synthetic data. Tests stay retired. LastDB builds run in CI only.

| Stage | Work | Proof |
| --- | --- | --- |
| 1. Contracts | Section 7. | CI compile, OpenAPI snapshot gate, review. |
| 2. Service | R2 bucket, public custom domain with listing off, CORS, cache rule, per-IP rate limit, lifecycle rules; the upload Lambda with the payment check, size caps, rate limit, and the charge transaction on `storage_used_bytes`; the hourly release job. Add a "Mailbox/Deliver object" row to the storage charging rule in exemem-infra `docs/cloud-byte-service-v2.md`. Add the bucket, domain, Lambda and release job to `config/unified-failure-review.toml`. | DEV: upload and GET; overwrite; unpaid upload refused; oversized upload refused; a PUT through the link with a different size or content is refused by R2; an upload adds its size to the sender's `storage_used_bytes`; an overwrite moves the bytes between accounts; the release job subtracts them within an hour of the end time, once, even when run twice; an upload over quota is refused with `quota.bytes` and charges nothing; listing the bucket refused; unknown address gives 404; a browser page on another origin can GET; lifecycle removes an old object. |
| 3. Client | `lastdb_node::mailbox`: secrets, addresses, bundles, seal and open, upload, parallel GETs, claiming a secret, check schedule. | DEV: two synthetic nodes exchange notes both ways; an object signed by the wrong key is dropped; a removed contact's address is not read. |
| 4. Addendum A | Invitations. | See Addendum A. |
| 5. Addendum B | Address changes. | See Addendum B. |
| 6. Addendum C | Deliver. | See Addendum C. |

## 9. Decisions

All settled on 2026-12-05:

| Decision | Result |
| --- | --- |
| `decision-2026-12-05-mailbox-on-r2` | One object per address in R2; uploads through a presigned URL for paid accounts; public GET, no listing; lifecycle expiry. Supersedes `decision-2026-12-04-dynamodb-discovery-board`. |
| `decision-2026-12-05-per-contact-mailbox-secrets` | One secret per contact; the address is the read permission; reads are not signed; the owner is the only hub; no peer discovery. Supersedes `decision-2026-12-05-mailbox-reads-signed-by-node-key`. |
| `decision-2026-12-05-deliver-any-data-any-endpoint` | Deliver means publishing any sealed data at a rotating address for any endpoint to read (Addendum C). Refines the Deliver row of `decision-2026-11-18-one-share-with-read-and-write-settings-deliver-share-org`. |
| `decision-2026-12-05-bulletin-posting-paid-exemem` | Uploading needs a currently paid account. |
| `decision-2026-12-05-bulletin-sender-pays` | Only the sender pays. Reading needs no account at all. |
| `decision-2026-12-05-mailbox-on-r2` (amended) | Mailbox and Deliver objects count toward the sender's `storage_used_bytes`, charged at signing and released by ExeMem's hourly job at the end time, through the existing storage charging rule. |
| `decision-2026-12-05-mailboxes-belong-to-nodes` | Only nodes have mailboxes. |
| `decision-2026-12-05-mailbox-replaces-message-relay` | This design replaces `design-exemem-encrypted-message-relay-20261204`. Do not build that relay. |
| `decision-2026-12-05-contact-first-invitations` | Invitations go to a known contact (Addendum A). |
| `decision-2026-12-04-publisher-online-invites` | The publisher's device signs the grant (Addendum A). |
| `decision-2026-12-04-gossip-recipient-grants` | A node checks the receiver's grant before it sends anything (Addendum B). A note grants nothing. |

No open decisions remain. Implementation is approved in the stages of section 8.

---

## Addendum A: first contact (invitations)

How a database owner gets a person into a shared database, using only the
service above.

![Invitation sequence](encrypted-mailbox-invite.svg)

*FIG. 1 — Bob gives Alice his contact link, Alice invites him, Bob accepts and joins.*

### How secrets travel

- **Contact link.** **Copy my contact** in People produces a link holding the
  node's signed contact (node key, encryption key, display name) and a **fresh
  secret** for whoever receives it. The node does not yet know who that is, so
  the secret is **unclaimed**: any object there that opens and verifies is
  shown to the person, by name and key fingerprint. The secret is claimed only
  when the person accepts a note from that signer (or the signer is already a
  People contact); after that only that signer is accepted there. Ignoring a
  note claims nothing, so a stranger who got hold of the link cannot lock the
  real contact out. An unclaimed secret that is not claimed in 30 days is
  dropped.
- **Invitation.** The invitation carries a secret the owner made for the
  invitee, so the invitee can write back later (Addendum B).

### The `invitation` note

Body: invite id, database identity, role, the exact grant reference, the join
material, the owner's contact card, and a secret the owner made for the invitee.
`slot` = invite id.

### Steps

**Before anything:** Alice (the owner) has a paid ExeMem account. Bob does not
need any account.

1. **Bob shares his contact link** with Alice any way he likes (chat, email),
   and only with her. Skip this if Alice already holds a secret from Bob.
2. **Alice invites.** She picks Bob and presses **Invite**; her app shows Bob's
   name and key fingerprint first.
3. **Alice's node signs the grant** for Bob's node key, with the chosen role and
   end, and publishes it through the normal signed-log path to R2. The grant
   exists before any note.
4. **Alice's node uploads her bundle for Bob**, now holding the invitation,
   sealed to Bob, at today's address for the secret Bob gave her.
5. **Bob's node reads it**: within 60 seconds if Bob has People open and the
   link is still unclaimed, otherwise when Bob next opens People or VectorPlace.
   It opens it, checks Alice's signature, and checks that the grant names
   Bob's node key.
6. **Bob decides:** *Alice invited you to «canvas» — Accept / Ignore*. A sender
   who is not yet a People contact is shown by key fingerprint.
7. **Bob accepts.** This is local; nothing goes back through the mailbox. Bob's
   node claims the secret for Alice, attaches the database with the grant and join material, keeps Alice's
   contact and secret, and catches up from R2.
8. **Alice sees Bob arrive** when Bob's node first connects to hers (Addendum
   B), and marks the invitation delivered.

### Keeping it delivered

Until delivered, Alice's node uploads the bundle with the invitation again each
UTC day (same invite, same grant, fresh contact card) under the new day's
address, until the invite ends (7 days by default). If her node is offline at
the day change, it uploads when it is back.

- **Cancel:** Alice's node drops the invitation from the bundle and uploads it
  again, and does not renew the grant. Grants only add, so the grant runs to its
  end time, as with removing any member.
- **Ignore:** nothing is sent. Bob's node remembers the invite id.

### Proof (stage 4)

DEV: an invitee with no account accepts an invitation from a paid owner; the
invitee is offline for two days, then online; an unknown sender is shown by
fingerprint; cancel removes the invitation; the canvas is usable after accept.

---

## Addendum B: address changes (for gossip)

How nodes that share a database keep reaching each other when an IP moves.
Gossip (passing mutation-log and snapshot changes) is its own design; it only
needs to know where to connect. This addendum keeps that current, and nothing
more.

![Address change sequence](encrypted-mailbox-discovery.svg)

*FIG. 2 — Bob connects to Alice from the invitation; when Alice moves, she puts
her new card in Bob's mailbox and Bob dials the new address.*

### Who talks to whom

The owner of a database is the only hub. The owner and each member hold each
other's secrets (from Addendum A). **Members never hold each other's secrets
and never write to each other.** There is no peer discovery.

### The `contact_card` note

Body: node key, device id, transport key hash, direct and relayed addresses.
`slot` = device id.

### Steps

1. **First connection.** Bob dials Alice from the card in the invitation:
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
5. **Repeat while recent.** Alice uploads the card again each UTC day for 7
   days, so a member that was offline still finds it.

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
   title), signs it, encrypts it with `link_key`, and uploads it to today's
   deliver address. ExeMem checks the paid account and the 10 MiB cap.
2. When the data changes, it uploads again to the same address; the new object
   replaces the old.
3. At each UTC day change it uploads the current version under the new day's
   address, even if nothing changed.

### Reading

1. The endpoint computes today's deliver address from the link and GETs
   `d/<address>`.
2. On a 404 it tries the previous days, up to 7, so the data stays readable
   while the publisher's node is offline for up to a week.
3. It decrypts with `link_key`, verifies the publisher's signature against the
   key in the link, and checks `issued_at_ms`.
4. To stay current it polls (for example every 60 seconds); the 30-second edge
   cache makes repeated reads by many viewers nearly free.

A browser does all of this with the standard Web Crypto API (SHA-256,
AES-GCM, Ed25519). No backend is needed.

### Revoking

Deliver has no per-reader revocation. The publisher makes a new secret and key,
hands out the new link, and uploads a small signed "revoked" object at the old
link's address for today, so old-link readers stop at once. Copies from earlier
days expire within 8 days; anyone who already read the data keeps what they read.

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

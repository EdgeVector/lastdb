# Encrypted mailbox

Date: 2026-12-05. Status: **approved for implementation by Tom on 2026-12-05**.
On 2026-12-06 Tom fixed the addresses, capped invites at 24 hours, and made an
invite the owner's install command. He then cancelled the gossip model:
"Let's cancel the gossip model since hole punching is hard." Node-to-node
connections are gone. Sync stays on the relay (`log.streams` head listing,
then `log.read`). An invite is store-and-forward through this mailbox.

A small messaging service on R2. A sender puts one sealed object at a fixed
secret address; anything that knows the address fetches it with a plain
public GET. Paid accounts upload Deliver objects and invite joins. An invite
request uses a one-time voucher instead of an account. ExeMem is not in the
read path, readers need no account, and nothing can list or guess addresses.

The service is deliberately minimal: an address, a sealed object, a lifetime,
the upload routes and one public read. Everything that uses it is an addendum:

- [Addendum A](#addendum-a-first-contact-invitations): first contact, so a
  database owner can invite a new node. The invite is two sealed objects.
- [Addendum C](#addendum-c-deliver-any-data-to-any-endpoint): Deliver, so a
  node can publish any data for any endpoint (a website, a dashboard) to read.
- [Addendum D](#addendum-d-member-lists-not-part-of-this-design): member lists,
  left to apps.

Tom approved this design for implementation on 2026-12-05, in the stages of
[section 8](#8-delivery-stages). Merging this document changes no running
service. Each stage ships through its own PR, with the normal checks and
deployment gates.

Replaces: the board model of `encrypted-bulletin-cloud-contract-v1.md` and
`contracts/exemem_cloud_api/src/bulletin.rs` (PR 2246, contract only, not
deployed; withdrawn and archived in private `EdgeVector/exemem-infra`), and the
org-brain design `design-exemem-encrypted-message-relay-20261204`. Addendum A
keeps the publisher-signed grant from
[Publisher-online invitations](publisher-online-invites.md) and replaces that
page's queue with two mailbox objects.
The withdrawn R2 gossip replication design (`gossip-replication.md`) and
gossip protocol 1.1 contract (`gossip-protocol-v1.md`) are archived in private
`EdgeVector/exemem-infra`. Sync stays on the relay.

## 1. Words

| Word | Meaning |
| --- | --- |
| **node keys** | A node's existing Ed25519 signing key and X25519 encryption key, from its People contact. No new keys. |
| **secret** | 32 random bytes. An invite secret names the request and response addresses. A Deliver secret names one link. |
| **address** | The SHA-256 name of one object for one secret (section 2). It does not change with the day. |
| **object** | What lives at an address: one sealed, signed envelope written by one sender. |
| **voucher** | 32 random bytes. The paid owner registers its hash. The joiner spends it once to upload the request. |
| **sender** | The paid ExeMem account that uploads an object, or the holder of an unused invite voucher. |
| **receiver** | Whoever can open the object: the owner or joiner of an invite, or anyone holding a Deliver link. |

## 2. Addresses

```
deliver address  = SHA-256("lastdb-deliver-v3"     ‖ 0x00 ‖ publisher_ed25519_public_key ‖ secret)
request address  = SHA-256("lastdb-invite-req-v1"  ‖ 0x00 ‖ invite_secret)
response address = SHA-256("lastdb-invite-resp-v1" ‖ 0x00 ‖ invite_secret)
```

Keys and secrets are 32 raw bytes each. There is no date. The domain strings
differ, so these addresses cannot collide. An invite object lives at
`m/<hex address>`. A deliver object lives at `d/<hex address>`. The invite
addresses use the existing `m/` prefix, so they need no new Cloudflare rule.

Invite request and response addresses are named by the invite secret alone
(Addendum A). A Deliver secret belongs to one publisher. Nothing uses a
per-contact mailbox address. No contract derives one, and the join does not
carry a per-contact mailbox secret. A contact link can still carry its own
secret. That secret is not join material and does not name an address.

- **Knowing the address is the permission.** Nobody can compute an address
  without the secret, a 256-bit name cannot be guessed, and the bucket allows no
  listing. Whoever has the address may read the object. Its contents are sealed,
  so a reader without the key sees only ciphertext.
- **One sender per address.** Each address has exactly one writer and is exactly
  one object. A read is one GET, never a listing.
- **The address is fixed for a secret.** A Deliver sender uploads again only
  when the object changes, at the same key. An invite object is uploaded once.
- **Replacing a Deliver link** mints a new secret and a new link key. The old
  address is abandoned. Removing a joined node stops renewal. The grant ends
  at its `until_ms`, which is at most 24 hours for an invite grant. There is
  no revocation.

## 3. Objects

```
request object  = JCS(header) ‖ seal(owner_x25519,  JCS(Signed<InviteRequest>), aad = JCS(header))
response object = JCS(header) ‖ seal(joiner_x25519, JCS(Signed<InviteJoin>),    aad = JCS(header))
deliver object  = JCS(header) ‖ aead(link_key,      JCS(Signed<DeliverBody>),   aad = JCS(header))
header          = { version: 1, kind: "mailbox" | "deliver", address, issued_at_ms }
```

- **Header-bound Ed25519 signatures:**
  - Standalone statements (`InviteToken`, `NodeContact`) sign
    `UTF8(DOMAIN) ‖ 0x00 ‖ JCS({body, signer, version})`.
  - Sealed object payloads (`InviteRequest`, `InviteJoin`, `DeliverBody`) sign
    `UTF8(DOMAIN) ‖ 0x00 ‖ JCS(header) ‖ 0x00 ‖ JCS({body, signer, version})`.
    Binding the full canonical `ObjectHeader` (`version`, `kind`, `address`,
    `issued_at_ms`) under the sender's Ed25519 signature prevents any symmetric
    `link_key` holder or intermediary from forging `issued_at_ms` or replaying
    an older signed body under a newer header.
- **Exact seal wire framing and key derivation:**
  - `deliver` (`d/<hex>`, minimum ciphertext trailer **29 bytes**):
    `0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)` using AES-256-GCM under
    `link_key` with `AAD = JCS(header)`. Every upload—including every update
    and revocation overwrite under a reused `link_key`—**must generate a fresh
    96-bit (12-byte) CSPRNG nonce**.
  - `mailbox` (`m/<hex>`, minimum ciphertext trailer **61 bytes**):
    `ephemeral_x25519_pk(32) ‖ 0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)`.
    Both `ephemeral_x25519_pk` and `recipient_x25519_pk` must be canonical
    (`bytes[31] & 0x80 == 0`, `u < 2^255 - 19`) and non-low-order;
    non-contributory X25519 outputs are rejected. The 32-byte AES-256-GCM key
    is derived via HKDF-SHA256 with
    `salt = "lastdb-mailbox-seal-v1"`, `ikm = shared_secret`, and
    `info = "lastdb-mailbox-seal-aes256gcm-v1" ‖ 0x00 ‖ ephemeral_x25519_pk(32) ‖ recipient_x25519_pk(32) ‖ address(32)`,
    then sealed with a fresh 96-bit CSPRNG nonce and `AAD = JCS(header)`.
- An invite request and an invite join are mailbox objects (Addendum A). There
  is no contact-card note.
- The receiver accepts an object only if the header and seal framing validate,
  it opens, the header-bound Ed25519 signature verifies, the proof or join
  scope/window bindings match, and the header matches the address it was read
  from. An object whose `issued_at_ms` is older than or equal to one already
  accepted at that address never wins.
- Deliver objects are described in Addendum C.

## 4. The service

### Write: ExeMem routes

| Route | Request | Response | Who may call |
| --- | --- | --- | --- |
| `POST /mailbox/v1/upload` | `kind`, `address`, `size`, `sha256` | A presigned R2 PUT URL for that one key, valid 5 minutes, bound to the size and checksum (plus `If-None-Match: *` for `m/`) | An authenticated account that is **currently paid**. |
| `POST /mailbox/v1/voucher` | `voucher_hash`, `address`, `ends_at_ms` | The stored hash, bound `address`, and end | An authenticated account that is **currently paid**. |
| `POST /mailbox/v1/invite-upload` | `voucher`, `address`, `size`, `sha256` | A presigned PUT for `m/<address>` with `If-None-Match: *`, at most 64 KiB | The holder of an unused, unexpired voucher bound to `address`. No account. |

ExeMem checks the payment, the size cap for the kind, a per-account rate limit
and the account's cloud storage quota (below), then signs the URL. The client uploads
straight to R2:

- **`m/<address>` is write-once.** Any `upload` or `invite-upload` to an
  `m/<address>` that already has a charge record is rejected with HTTP `409`
  `already_exists`. ExeMem enforces this with a conditional DynamoDB charge-record
  create (`attribute_not_exists`) and presigns the R2 PUT with `If-None-Match: *`.
- **Live `d/<address>` objects are owner-bound.** Every live `d/<address>`
  charge record belongs to its creating `user_hash`. A same-account upload
  overwrites the object and restarts its lifecycle; a cross-account upload to a
  live `d/<address>` is rejected with HTTP `403`.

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
  record (`attribute_not_exists` for write-once `m/<address>`, answering HTTP
  `409` `already_exists` if one exists) and does `ADD storage_used_bytes :size`
  with the same quota condition as `blob/put` and `log/append`
  (`attribute_not_exists(storage_used_bytes) OR storage_used_bytes <= :max_before`,
  `:max_before = quota - size`). Over quota answers the existing HTTP 429
  `rate_limited` / `quota.bytes`, and nothing is charged.
- **Overwrite (`d/<address>` only, same account only).** `m/<address>` never
  overwrites (HTTP `409` `already_exists`). For `d/<address>`, if a live charge
  record exists for a different `user_hash`, ExeMem rejects the request with
  HTTP `403`. When the same `user_hash` uploads a new version of its live
  `d/<address>`, one transaction replaces the old record (conditional on it
  being exactly the record read and owned by that `user_hash`), replaces it with
  the new record, and adjusts `storage_used_bytes` on that same account by the
  net size delta under the quota condition. The clock restarts. R2's lifecycle
  age also restarts on a new upload, so the two stay in step.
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
- **An invite past its token end** still counts until the charge is released,
  because the object still occupies R2 until then. Readers stop at the token end.

### Read: a public GET

```
GET https://mailbox.dev.lastdb.com/m/<hex address>     → the object, or 404 (DEV)
GET https://mailbox.lastdb.com/m/<hex address>         → the object, or 404 (PROD)
GET https://mailbox.dev.lastdb.com/d/<hex address>     → the object, or 404 (DEV)
GET https://mailbox.lastdb.com/d/<hex address>         → the object, or 404 (PROD)
```

DEV is `mailbox.dev.lastdb.com` and PROD is `mailbox.lastdb.com`.

- The bucket is served on a custom domain with public read and **no listing**.
  No account, no ExeMem call. A missing object and an empty mailbox are the same
  404.
- CORS allows GET from any origin, so a web page can read it (Addendum C).
- A Cloudflare cache rule keeps objects and 404s at the edge for 30 seconds.
  That bounds what a busy or abusive reader can cost; cached reads are free. A
  rate limit per IP covers the rest.

### Expiry

R2 lifecycle rules delete objects by age since their last upload: `m/` after 2
days, `d/` after 8 days. For `d/`, a same-account re-upload overwrites the same
key and restarts that age; `m/` is write-once. The charge for an upload ends at
that upload's time plus the lifecycle for its prefix. A same-account `d/`
overwrite replaces the previous charge.

An invite object is written once. Its readers stop at the token end, at most
24 hours after `issued_at_ms`, which is inside the 2-day `m/` lifecycle, so
nobody refreshes it. A 404 is empty. Lifecycle deletes the object.

A deliver object names no expiry of its own. It stays until the 8-day `d/`
lifecycle after its last upload, which is the upload that wrote the current
bytes. That bound is longer than any deliver expiry because there is no
shorter one, and nothing in a deliver object outlives the lifecycle. The
publisher does not refresh an unchanged object. A reader who finds a 404 treats
the link as empty.

### Reading a mailbox

A read is one GET of that address. While an invite is open, the owner's node
checks the request address once at startup and then every 60 seconds while the
node is running, and stops when the invite is redeemed or ends. The joiner
checks the response address starting at 5 seconds, backing off to at most 60
seconds, until the invite ends (Addendum A). A Deliver viewer polls only while
it is showing the data (Addendum C). There is no node-to-node connection and
no unclaimed-link poll.

## 5. Security and privacy

| Party | Learns | Cannot |
| --- | --- | --- |
| ExeMem (and Cloudflare) | Which paid account asked to upload to which address, object sizes, times, and the IP addresses that read each address. Because it sees the uploading account, ExeMem can link that account to a fixed address over time. No reader accounts: reads are anonymous. | Open objects, forge an object a receiver accepts, compute any address, or list the bucket. |
| Someone with a node's public key | Nothing about that node's other objects. | Compute an invite or deliver address without the secret. |
| Someone who intercepts an invite token | The owner's signed contact, the invite secret, the voucher, the database identity, the role, and the end. The token is a bearer secret only until it is redeemed. | Sign a grant, redirect the voucher to another address, or upload more than the one request. The voucher is bound to `m/<request_address>`, `m/` is write-once, and the first upload of the voucher wins. A later upload is rejected. After redemption a copy in shell history or the process list is useless: the voucher is single use and the join is sealed to the joiner's key. |
| A removed member | Nothing new. | Keep using the database after `until_ms`. Removal stops renewal. The grant ends at that time, at most 24 hours for an invite grant. There is no revocation. |

A fixed address lets anyone who can see bucket traffic link repeated reads
and writes to the same contact pair over time. Daily rotation used to prevent
that. It still never reveals the receiver's key or identity. Tom accepted this
tradeoff.

- **Spam:** paid accounts get upload links, with per-account rate limits, and
  only to addresses they know. An invite voucher pays for one 64 KiB object
  and is then dead. Every object counts against the registering account's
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
| Edge cache | 30 s, objects and 404s |
| Invite token and voucher | at most 24 hours after issue (the default). Longer is rejected. The grant ends no later than the token. Inside the 2-day `m/` lifecycle, so an invite object is not refreshed. |
| Invite upload | one object, at most 64 KiB, one use of the voucher |
| Lifecycle | `m/` 2 days, `d/` 8 days, from the last upload. No refresh of an unchanged object. |

Starting values, to be confirmed with CI product operations.

At list prices (R2: $0.36 per million GETs, $4.50 per million uploads, $0.015
per GB-month, free egress; Lambda about $0.30 per million calls):

| Case | GETs per month | Cost per month |
| --- | --- | --- |
| Deliver viewer, open 8 hours a day, refreshing every 60 s | at most 0.014 M before the edge cache | at most $0.005 per viewer |

An invite is two objects of at most 64 KiB. Each side makes at most about
1,440 GETs per open invite per day, and the 24-hour end caps that (Addendum A).
Deliver to a large audience is the only cost that grows on its own; the
30-second edge cache holds it to about two uncached reads per minute per
object at each Cloudflare location, however many viewers there are.

Uploads cost about $4.80 per million including the Lambda that signs them.
Storage is charged to the sender's quota (section 4). An invite's two objects
are charged for 2 days from their uploads. A Deliver link holds one object of
up to 10 MiB, charged for 8 days from its last upload. The invite request is
charged to the paid account that registered the voucher.

Why not DynamoDB: reads would need a Lambda and usually an API Gateway in front
(about $1.36 per million calls), an ExeMem account for every reader, and a
400 KB item cap, and Deliver could not be read by a plain web page. R2 needs
none of that. This supersedes `decision-2026-12-04-dynamodb-discovery-board`.

## 7. Contract changes

| Where | Change |
| --- | --- |
| `contracts/exemem_cloud_api` | Mailbox upload (write-once `m/<address>` with HTTP 409 `already_exists`, owner-bound live `d/<address>` with HTTP 403 on cross-account overwrite), plus `POST /mailbox/v1/voucher` (paid; stores a hash bound to `m/<address>`) and `POST /mailbox/v1/invite-upload` (voucher, no account, 64 KiB, HTTP 409/429). Regenerate the OpenAPI snapshot. |
| `contracts/encrypted_mailbox` | Fixed addresses, invite request and response addresses, the invite token, request (with joiner X25519 `encryption_key`), join, voucher hash, Deliver links, the object envelope and exact seal framing/HKDF constants, canonical X25519 validation, and header-bound signing checks. Pure Rust, no I/O. No contact-card note. |

## 8. Delivery stages

Each stage ends with a live proof on DEV, using CI product operations and
synthetic data. Tests stay retired. LastDB builds run in CI only.

| Stage | Work | Proof |
| --- | --- | --- |
| 1. Contracts | Section 7. | CI compile, OpenAPI snapshot gate, review. |
| 2. Service | R2 bucket, public custom domain with listing off, CORS, cache rule, per-IP rate limit, lifecycle rules; the upload Lambda with the payment check, size caps, rate limit, write-once `m/` (`attribute_not_exists` + `If-None-Match: *`), owner-bound `d/`, and the charge transaction on `storage_used_bytes`; the hourly release job. Add a "Mailbox/Deliver object" row to the storage charging rule in exemem-infra `docs/cloud-byte-service-v2.md`. Add the bucket, domain, Lambda and release job to `config/unified-failure-review.toml`. | DEV: upload and GET; same-account `d/` overwrite updates that account's `storage_used_bytes` by the size delta; cross-account overwrite of a live `d/` address is refused with HTTP 403; a second upload to an existing `m/` address is refused with HTTP 409 `already_exists`; unpaid upload refused; oversized upload refused; a PUT through the link with a different size or content is refused by R2; an upload adds its size to the sender's `storage_used_bytes`; the release job subtracts them within an hour of the end time, once, even when run twice; an upload over quota is refused with `quota.bytes` and charges nothing; listing the bucket refused; unknown address gives 404; a browser page on another origin can GET; lifecycle removes an old object. |
| 3. Client | `lastdb_node::mailbox`, off unless `LASTDB_MAILBOX=1`. Consent-code invites do not call it. Seal to the receiver, request the 5-minute upload URL, PUT the signed size and SHA-256, register a voucher, and GET `m/` and `d/` from the public host. HTTP 409 on `m/` is write-once. HTTP 403 on another account's live `d/` is a typed error. | DEV: `scripts/operations/mailbox_dev_proof.py` prints BLOCKED and exits 0 when `mailbox.dev.lastdb.com` is not attached. A request signed by the wrong key is dropped; the owner signs the grant only for the joiner key in the proof. |
| 4. Addendum A | `lastdb mailbox invite`, off unless `LASTDB_MAILBOX=1`. Create prints one install-and-redeem command. On DEV it starts with `LASTDB_ENV=dev`. The token is the last argument. The command installs LastDB from the signed stable channel, verifies that install, then redeems. Redeem verifies the signed release, stores the sealed request, then spends the voucher. A retry that finds its own object continues. The running owner polls every 60 seconds, signs the grant on the signed log, and uploads the join. The joiner polls from 5 seconds up to 60. The grant ends at `until_ms`. Consent-code invites do not call this path. | DEV proof waits until the voucher routes are deployed. |
| 5. Voucher service | In exemem-infra: the voucher route, a voucher table that stores the hash bound to `m/<address>`, single use, and a TTL of at most 24 hours. The invite upload verifies the bound address, burns the hash, creates the write-once charge record, and presigns one `m/` object of at most 64 KiB with `If-None-Match: *`. | DEV: the paid owner registers a hash bound to `m/<address>`; an invite upload to a different address is refused with HTTP 403; the joiner uploads once; a second upload is rejected (403/409); an end later than 24 hours is rejected; ExeMem's stored item is the hash and bound address, not the voucher. |
| 6. Addendum C | Deliver. | See Addendum C. |

## 9. Decisions

All settled on 2026-12-05:

| Decision | Result |
| --- | --- |
| `decision-2026-12-05-mailbox-on-r2` | One object per address in R2; uploads through a presigned URL for paid accounts; public GET, no listing; lifecycle expiry. Supersedes `decision-2026-12-04-dynamodb-discovery-board`. |
| `decision-2026-12-05-per-contact-mailbox-secrets` | One secret per contact; the address is the read permission; reads are not signed; the owner is the only hub; no peer discovery. Supersedes `decision-2026-12-05-mailbox-reads-signed-by-node-key`. Nothing uses that address after Addendum B, so it is removed. The join does not carry the secret. |
| `decision-2026-12-05-deliver-any-data-any-endpoint` | Deliver means publishing any sealed data at a fixed address for any endpoint to read (Addendum C). Refines the Deliver row of `decision-2026-11-18-one-share-with-read-and-write-settings-deliver-share-org`. |
| `decision-2026-12-06-fixed-mailbox-addresses` | Addresses are fixed: `lastdb-deliver-v3`, no day. Invite request and response use `lastdb-invite-req-v1` and `lastdb-invite-resp-v1`. The per-contact mailbox address is unused after Addendum B and is removed. An invite and its grant last at most 24 hours. An unchanged object is not refreshed. Tom accepted the fixed-address privacy tradeoff. |
| `decision-2026-12-05-bulletin-posting-paid-exemem` | Uploading needs a currently paid account, except one invite request, which spends a voucher that paid account registered. |
| `decision-2026-12-05-bulletin-sender-pays` | Only the sender pays. Reading needs no account at all. |
| `decision-2026-12-05-mailbox-on-r2` (amended) | Mailbox and Deliver objects count toward the sender's `storage_used_bytes`, charged at signing and released by ExeMem's hourly job at the end time, through the existing storage charging rule. |
| `decision-2026-12-05-mailboxes-belong-to-nodes` | Only nodes have mailboxes. |
| `decision-2026-12-05-mailbox-replaces-message-relay` | This design replaces `design-exemem-encrypted-message-relay-20261204`. Do not build that relay. |
| `decision-2026-12-05-contact-first-invitations` | An invite is the owner's command line. It installs LastDB and the app from the official signed release channel and hands the new node an invite token. The new node uploads a sealed request; the owner's node signs the grant for the joiner key in the proof (Addendum A). |
| Inline invite token (Tom, 2026-12-06) | The token is an argument of that one command. It is a bearer secret only until redemption. The voucher is single use and the join is sealed to the joiner's key, so a copy in shell history or the process list is useless after that. The voucher is spent only after the signed release is verified and the sealed request is stored locally. |
| `decision-2026-12-04-publisher-online-invites` | The publisher's device signs the grant (Addendum A). |
| `decision-2026-12-06-store-and-forward-invites` | Node-to-node connections are gone. An invite is two mailbox objects. Sync stays on the relay (`log.streams`, then `log.read`). Supersedes `decision-2026-12-04-gossip-recipient-grants`. |
| Removing a member (Tom, 2026-11-30) | There is no revocation. Removal stops renewal. The grant ends at its `until_ms`, at most 24 hours for an invite grant. |

No open decisions remain. Implementation is approved in the stages of section 8.

---

## Addendum A: first contact (invitations)

How a database owner gets a new node into a shared database. The invite is
store-and-forward through ExeMem. There is no node-to-node connection and no
session. Sync stays on the relay: `log.streams` head listing, then `log.read`.
The mailbox carries the invite request, the invite join, and Deliver.

This follows [publisher-online invitations](publisher-online-invites.md) where
that design still fits.

The same rules:

- The owner's device signs an ordinary grant. There is no new grant kind.
- Two messages: the joiner signs the request and seals it to the owner, and the
  owner signs the join and seals it to the joiner.
- The token carries no database read key. The read key is in the join.
- ExeMem carries ciphertext. It does not grant access.
- One device decides. It binds the first valid request, publishes the grant on
  the signed log, then uploads the join. Removing the member stops renewal.
  The grant ends at its `until_ms`, at most 24 hours for an invite grant.
  There is no revocation (Tom, 2026-11-30). The invite secret cannot open the join.

Where this differs, and why:

- The link is one command line, with the token inline as an argument. It
  installs LastDB and the app from the official signed release channel only,
  and verifies that release before it spends the voucher. publisher-online
  assumed the apps were already installed.
- There is no session and no per-connection nonce. The request address, and the
  signed sealed request, take that nonce's place.
- The transport is two fixed objects under `m/`, not a queue.
  publisher-online let the same recipient retry. Here ExeMem accepts the
  voucher once, so any later upload is rejected.
- If the owner is offline, the invite expires at its end. publisher-online held
  the request until the publisher returned. The 24-hour cap is the wait.

### The command

The owner makes the invite. What the owner sends is one command, with the
token inline as its last argument (Tom, 2026-12-06). On DEV the command starts
with `LASTDB_ENV=dev`.

```
LASTDB_ENV=dev sh -c "$(cat <<'LASTDB_INVITE'
…install from the signed stable list, then redeem…
LASTDB_INVITE
)" invite <base64url-token>
```

PROD omits the `LASTDB_ENV=dev ` prefix. The shell installs the newest active
stable release for this machine. The owner's node reads that entry from the
signed node list and embeds its archive URL and hashes. The shell accepts only
an `EdgeVector/lastdb` or `EdgeVector/homebrew-lastdb` archive URL, checks the
archive and binary hashes, and on Apple silicon checks the Developer ID
signature and notarization before it runs a downloaded binary. It uses an
existing install only when those binaries match the signed release. It runs
`lastdb service install` when `current/` is absent, and `lastdb setup` when
`identity.key` is absent. `LASTDB_MAILBOX=1` is set only on the redeem
invocation, not in the service definition. Redeem calls
`require_verified_release`, stores the sealed request, and only then spends
the voucher. A failed install or verify leaves the voucher unused.
`lastdb mailbox invite redeem <token>` remains the direct command for a node
that already has LastDB. App install is a later piece.

On a retry, an upload rejected because the voucher is already used makes the
node GET the request address. If the stored object matches its own request,
it carries on to polling the response address. Only a stored object that does
not match is reported as an invite already used by someone else.

The token is a bearer secret only until it is redeemed. The voucher is single
use, and the join is sealed to the joiner's key, so a token copied into shell
history or seen in the process list is useless once it has been redeemed.
Before redemption, the window is the 24-hour cap. The owner sees the joiner's
name and key fingerprint and can remove that node. Removal stops renewal, and
the grant ends at its `until_ms`. There is no revocation.

### The invite token

`Signed<InviteToken>`, domain `lastdb-invite-token-v1`. The owner's node key
signs it. That signed token is the owner's signed contact. The body holds:

| Field | Meaning |
| --- | --- |
| `node_key` | The owner's Ed25519 key. |
| `encryption_key` | The owner's X25519 key. The joiner seals the request to this key. |
| `display_name` | The owner's name, shown with the key fingerprint. |
| `invite_secret` | 32 random bytes. It names the request and response addresses. |
| `voucher` | 32 random bytes. The one-time upload voucher. |
| `database_id` | The database the grant will name. |
| `role` | The role the owner will grant. |
| `issued_at_ms`, `ends_at_ms` | The token ends at most 24 hours after it was issued. That is the default. A later end is rejected. |

The token does not contain a grant or the read key. There is no joiner key to
sign a grant for until the request arrives.

### Addresses

```
request  = SHA-256("lastdb-invite-req-v1"  ‖ 0x00 ‖ invite_secret)
response = SHA-256("lastdb-invite-resp-v1" ‖ 0x00 ‖ invite_secret)
```

Both objects live at `m/<hex>`. They use the existing 2-day `m/` lifecycle, so
no new Cloudflare rule is needed. The domains differ from each other and from
`lastdb-deliver-v3`.

### Creating the invite

The owner's node has a paid account. It registers the voucher with ExeMem on
`POST /mailbox/v1/voucher`. The body is the voucher hash from
`voucher_hash` (`lastdb-invite-voucher-v1` ‖ 0x00 ‖ voucher), the bound
`address` (`request_address`), and an end time at most 24 hours out. ExeMem
stores the hash, bound `m/<address>`, the single-use bit, the 64 KiB cap, and
the end. It does not store the raw voucher.

### Redeeming

1. The new node installs LastDB and the app from the signed release channel
   and verifies that release. It reads the token from the command argument
   and checks the owner's signature, canonical X25519 key, and the end time.
   It does not spend the voucher during install.
2. It generates its node keys and builds an `InviteRequest`: its node key, its
   canonical non-low-order X25519 `encryption_key`, its display name, and
   `proof = SHA-256("lastdb-invite-proof-v1" ‖ 0x00 ‖ secret ‖ joiner_ed25519_pk ‖ joiner_x25519_pk ‖ owner_ed25519_pk ‖ request_address)`.
   It signs that bound to its `ObjectHeader`
   (`lastdb-invite-request-v1` ‖ 0x00 ‖ `JCS(header)` ‖ 0x00 ‖ `JCS(unsigned)`)
   and seals it to the owner's encryption key (section 3). It persists the
   sealed request, or its hash, locally before uploading.
3. Only after that succeeds does it spend the voucher. It uploads the request
   to the request address with `POST /mailbox/v1/invite-upload`. The voucher
   stands in for an account. The object is at most 64 KiB. A failed install
   never burns the invite.
4. ExeMem hashes the voucher, verifies it is unused, unexpired, and bound to
   `address`, atomically burns it and creates the write-once charge record for
   `m/<address>` (answering HTTP `409` `already_exists` if a charge record
   already exists), and presigns one PUT with `If-None-Match: *`. Any later
   upload is rejected. The first redeemer wins. On a retry, a rejection because
   the voucher is already used makes the node GET the request address. If the
   stored object matches its own request, it carries on to polling the
   response address. Only a mismatch is reported as an invite already used by
   someone else.
5. While the invite is open, the owner's node checks the request address once
   at startup and then every 60 seconds while the node is running. It stops
   when the invite is redeemed or ends. It verifies the token window
   (`now_ms < token_ends_at_ms` and `header.issued_at_ms < token_ends_at_ms`),
   checks the joiner's header-bound signature and canonical `encryption_key`,
   and compares the recomputed proof in constant time. It signs the ordinary
   grant for that joiner key only, through the normal signed-log path, with the
   token's database and role, ending no later than the token. It then uploads
   an `InviteJoin` to the response address on its paid account. The join is
   signed by the owner bound to its `ObjectHeader`
   (`lastdb-invite-join-v1` ‖ 0x00 ‖ `JCS(header)` ‖ 0x00 ‖ `JCS(unsigned)`)
   and sealed to the joiner's `encryption_key` from the request (section 3). It
   carries the joiner key, the database, the role, the grant entry hash, the
   grant end, and the read key. It does not carry a per-contact mailbox secret.
   Catch-up is the relay the app already uses.
6. The new node checks the response address starting at 5 seconds, backing off
   to at most 60 seconds, until the invite ends. It verifies the token window
   (`now_ms < token_ends_at_ms` and `header.issued_at_ms < token_ends_at_ms`),
   verifies the owner's header-bound signature against the token, checks that
   the join names its key, matches the token's `database_id` and `role`, and
   has `grant_until_ms` in `(token_issued_at_ms, token_ends_at_ms]`, attaches
   the database, and catches up from R2.
7. The owner sees the joiner's name and key fingerprint. Removing that node
   stops renewal. The grant ends at its `until_ms`, which is at most 24 hours
   for an invite grant. There is no revocation.

That cadence puts at most about 1,440 GETs per open invite per side per day on
ExeMem. The 24-hour end caps the total.

An invitee has no paid account and cannot upload anything else. If the owner
is offline, the invite expires when the token ends. The joiner stops reading.

### Proof (stage 4)

DEV: a new node with no paid account runs the owner's command with the token
inline; it verifies the signed release before spending the voucher; a failed
install leaves the voucher unused; it persists its sealed request and then
uploads once; a retry rejected because the voucher is used finds its own
object at the request address and continues, and a different object is
reported as already used; the owner is offline and the invite
expires; the owner is online, the joiner attaches, and catch-up is
`log.streams` then `log.read`; the owner sees the joiner's name and
fingerprint; removing that node stops renewal and the grant ends at its
`until_ms` (at most 24 hours); a token older than 24 hours is refused.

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
   title), signs it bound to its `ObjectHeader`
   (`lastdb-deliver-body-v1` ‖ 0x00 ‖ `JCS(header)` ‖ 0x00 ‖ `JCS(unsigned)`),
   encrypts it with `link_key` and a **fresh 96-bit CSPRNG nonce** into
   `0x01 ‖ nonce(12) ‖ ciphertext ‖ tag(16)` with `AAD = JCS(header)`, and
   uploads it to the fixed deliver address. ExeMem checks the paid account,
   same-account ownership of any live `d/<address>`, and the 10 MiB cap.
2. When the data changes, it uploads again to the same address with a newly
   generated 96-bit CSPRNG nonce and newer `issued_at_ms`; the new object
   replaces the old. An unchanged object is not uploaded again.

### Reading

1. The endpoint computes the deliver address from the link and GETs
   `d/<address>` once.
2. A 404 means empty. The last upload stays until the 8-day lifecycle, so a
   publisher that is offline for less than that long leaves the last version
   in place. After the lifecycle deletes it, the link is empty.
3. It checks the header and `0x01` envelope framing, decrypts with `link_key`
   and `AAD = JCS(header)`, verifies the publisher's header-bound Ed25519
   signature against the key in the link, and checks `header.issued_at_ms`
   freshness.
4. To stay current it polls (for example every 60 seconds); the 30-second edge
   cache makes repeated reads by many viewers nearly free.

A browser does all of this with the standard Web Crypto API (SHA-256,
AES-GCM, Ed25519). No backend is needed.

### Replacing a link

Deliver has no per-reader grant end. The publisher makes a new secret and key,
hands out the new link, and uploads a small signed object at the old link's
address whose content type is `revoked`, so old-link readers stop at once.
That upload overwrites the same key. The object then lasts until the 8-day
lifecycle. Anyone who already read the data keeps what they read. This does
not end a database grant. An invite grant ends only at its `until_ms`.

### Shared databases

The open-link shared database of
`decision-2026-11-18-one-share-with-read-and-write-settings-deliver-share-org`
is one kind of Deliver: its `DeliverBody` holds the database identity, where its
snapshot and log live in R2, and the read key. A reader follows that pointer.

### Proof (stage 6)

DEV: a node delivers a small dashboard; a static web page on another origin
opens the link and shows it; the publisher updates it and the page shows the
change within about a minute; the publisher goes offline for two days and the
page still shows the last version; after the publisher replaces the link,
the old link shows content type `revoked` and the new link works.

---

## Addendum D: member lists (not part of this design)

The service gives members no list of the other members. If people want one, an
app can provide it: a member-list app runs in the shared database, each member
writes its own entry, and everyone with access sees it through the normal
shared data. It can be built later with no change to the mailbox.

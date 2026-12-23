# LastDB relay protocol (open)

Status: built. The reference relay in this repository and the LastDB Cloud relay
(DEV and PROD) serve it. First written as a design on 2026-11-19; `log.streams`,
the `snapshot` entry and `log.trim` were added on 2026-11-22 and 2026-11-23, `blob.list`
and `blob.drop` on 2026-11-24.
Companion to `docs/designs/cloud-api.md`. What a node keeps on disk is in
`docs/home-format.md`.

Proposed extension: [publisher-online invitations](publisher-online-invites.md)
keeps ordinary owner-signed grants and adds the People/VectorPlace link
flow, with LastDB Cloud carrying encrypted requests and responses. The earlier
[offline admission proposal](offline-single-use-invites.md) is withdrawn.
The replacement is a review draft, not implemented behavior.

> **Non-normative behavioral guide.** The canonical wire contract lives in code under
> `contracts/relay_protocol` and `contracts/mutation_log` (current revision: `1.7`).
> `contracts/snapshots/lastdb-cloud-relay.openapi.json` is generated from those crates
> (`cargo run -p relay_protocol --features schema --bin relay-protocol-openapi`) and is never
> edited by hand. If this prose ever disagrees with the crates or generated OpenAPI snapshot,
> the code wins. See "Contract rule" below.

**Goal:** smallest open protocol so anyone can stand up a relay if LastDB Cloud
goes down. Signed data is relay-independent. LastDB Cloud = conforming relay +
account/billing service. No dual paths, fallback, or unit tests.

## Trust

Canonical acceptance is **local** (`AcceptEntry`). Relays store, serve, and
apply a **spam/cost gate** from owner-signed grant metadata. That gate
is **not** AcceptEntry: the relay does **not** decrypt payloads, check the
causal floor or `seen`, or run full merge (it only rejects member
`data` entries whose `time` is too far in the future; see "Order value").
Nodes still verify everything
locally, so the trust model is unchanged — a relay that lets junk through,
or wrongly refuses, **cannot** make honest nodes disagree. It can only
withhold, which is the same as data loss, already handled by failover
through the owner-signed `relays` entry.

**Logs are append-only and never trimmed**, except product erase and the one trim
below: the owner of a database, personal or shared, asks the relay to drop the entries
that a snapshot covers (`log.trim`).
Grants exist only as signed chain entries. The relay’s grant index
is **derived** from owner-signed creation/grant entries it has verified
for gating — never a side channel. People carries signed heads for
comparison only.

**Grants only add; there is no revoke.** Every grant entry holds a grant end,
`until_ms`: the time (milliseconds since the epoch, exclusive) when it ends.
A grant without one does not decode, and a relay refuses it.
A grant may also carry `renew_until_ms` (renew-until), the owner's renewal intent;
the relay ignores it and checks only `until_ms`. The relay
stops serving the grantee at that time by its own clock: no read, no member
entry, no blob upload. Renewal is a later grant with a later end, and
removing a member is not renewing. At any moment a
grantee holds the strongest role among its grants still in force: the grant
index is the union of the grant entries, and their order does not matter. No
entry ends, shortens or narrows a grant, and the owner cannot end one early
(decision D10 of the LastDB Cloud design). A grant entry keeps a
retired list's `u16` count in its signed bytes, always zero, and an entry with
the role `revoked` does not decode: a relay refuses it.

**The relay makes no snapshot.** It holds entries and blobs, and never a
record. A snapshot is the owner's: the native files of its
store as blobs, named by a owner-signed `snapshot` entry (see "The
`snapshot` entry"). The relay stores both like any entry and any blob, and
reads the entry only when a `log.trim` names it.

**What the relay can read.** In a personal database and in a shared database
every `data` and `schema` payload is sealed with the database read key before
it is signed, and a member's proposal is sealed to the owner's node key
instead (`cloud-api.md`, "Proposals are sealed to the owner"). The relay sees
the count, sizes and times of entries, and the fixed namespace `sealed`. Grant, creation, heads and relays metadata stay
signed plaintext so the relay can gate without opening content.

File blobs may be dropped after a owner
`blob_delete` chain entry that does not name a digest still referenced by
an accepted log entry (including `bundle` blobs). Product erase: LastDB Cloud
`manage`/`delete` erases that database’s logs and blobs on the relay
(`database_id` stays tombstoned); `account`/`deactivate` erases all of
that owner’s relay data.

## Order value

The `time` of a frame is the order value of an entry: a time in
milliseconds, set when the write was made (a refusal still names it as the field
`entries.time`). A node accepts an entry only if its
value is above the previous entry of the same stream, above every entry it
cites in `seen`, and below `4102444800000` (2100-01-01 in milliseconds).
Nothing else ties the value to the entries before it. An author signs the
larger of its clock and one more than the highest value it has seen, so a
write made after another is always above it. Records resolve by
`(time, signer, stream)`: the higher position wins.

**Relay future-time guard (member entries).** Relays do not run causal
`AcceptEntry` checks, but as a spam/clock-skew guard on `log.append`, a relay
checks every admitted member entry with `relay_protocol::member_time_allowed`.
This includes proposals and unfamiliar operations because every signed header
carries `time_ms`. An entry more than five minutes ahead of the relay's clock
returns **400** `invalid_request`, field `entries.time`. The relay takes one
clock reading per batch. Owner entries are exempt.

## Surface

```
POST /relay/v5/log/append
POST /relay/v5/log/read
POST /relay/v5/log/streams
POST /relay/v5/log/trim
POST /relay/v5/blob/put
POST /relay/v5/blob/get
POST /relay/v5/blob/list
POST /relay/v5/blob/drop
POST /relay/v5/database/reset
POST /relay/v5/log/changed
```

There is one protocol, `relay_protocol::PROTOCOL` (`"5"`), under `/relay/v5/`. The LastDB node
and the reference relay of this repository speak it and no other.

Batching/caps match cloud-api. **Every** relay request is signed
(`nodeSignature` + `X-LastDB-Relay-Protocol`), including reads.
A node also sends `User-Agent: lastdb/<build version>` (`relay_protocol::user_agent`). It is not
signed and grants nothing; a relay logs it with every refusal and failure, so a failure names the
version that caused it.

### Request signature (`nodeSignature`)

Every request carries the 6 required headers from `relay_protocol::headers` (`X-LastDB-Relay-Protocol`,
`X-LastDB-Signer`, `X-LastDB-Database-Id`, `X-LastDB-Issued-At`, `X-LastDB-Nonce`,
`X-LastDB-Signature`). The Ed25519 signature (86-character unpadded base64url)
is computed by `relay_protocol::sign_request_headers` and verified by `relay_protocol::verify_request`:

| Header | Role |
|---|---|
| `X-LastDB-Relay-Protocol` | the protocol of the path: `"5"` (`relay_protocol::PROTOCOL`) under `/relay/v5/`; any other value → **426** `upgrade_required` |
| `X-LastDB-Signer` | caller’s non-weak Ed25519 public key (64 lowercase hex) |
| `X-LastDB-Database-Id` | target database id (64 lowercase hex, must match body `database_id`) |
| `X-LastDB-Issued-At` | unix seconds (skew ±`relay_protocol::SKEW_SECS`, 60 s) |
| `X-LastDB-Nonce` | 32 random bytes as 64 lowercase hex (replay protection ≥2× skew retention) |
| `X-LastDB-Signature` | 86-char unpadded base64url Ed25519 signature over `signed_message` |

Wire lines (`relay_protocol::signed_message`), signed as `"cloud.request" ‖ 0x00 ‖ message`:

```
POST\n<host>\n<path>\n<signer>\n<database_id>\n<body_sha256 hex>\n<issued_at>\n<nonce>
```

`<host>` is the host the request is sent to, lowercase, without the default port of its scheme
(`relay_protocol::request_host` of the relay's base URL: the HTTP `Host` value). The relay
verifies against the host it serves, from a source it trusts (LastDB Cloud: the domain name the
API gateway reports; the reference relay: the `Host` of the request). So a request signed for
one relay, DEV, does not verify at another, PROD, inside the clock window.

Bad, replayed, weak-key, out-of-skew, or missing signature headers → **401** `unauthorized`.

### Relay-side access gating (from grant entries)

Since 2026-12-03, direct versus proposal writes are decided by grants only
(`write` = direct on the member's own stream, `submit` = proposal); no creation
policy, no database kinds. Readers and the owner discover every write-grant
member's direct stream with `log.streams`. Members with `write` append sealed
direct record entries to their own device streams, citing an owner-signed grant
in `seen`. Snapshots and trim remain owner-controlled. Blob cleanup
fences the published streams of every writer when any write grant exists,
including members (by contiguous head only for member streams; see `blob.drop`).

The relay keeps a **per-`database_id` grant index**, updated as it accepts
owner-signed `creation` / `grant` entries. The index is the union of the
grants, so it does not depend on their order.

**Owner.** Always allowed. The relay learns the owner node key from
the `creation` entry, verified against `database_id` (the db public key) and
the creation signature.

**`log.append`.** Accepted only when the signing `signer` is the
owner, **or** a owner-signed grant in that database’s chain
gives that key **`submit`** or **`write`** and is in force (its `until_ms`,
if any, has not passed by the relay's clock). A member holding `submit` may
append only `data` entries with `stream = proposal` to its own stream. A member
holding `write` may append direct data entries to its own stream. The relay
also accepts proposal entries from that member so a promotion from `submit`
to `write` can finish uploading proposals signed before the promotion.
Member bundles and the owner kinds remain the owner’s alone
(403 `forbidden`). When the last such grant ends, new appends get **403**
`forbidden`. Entries the relay already stored before the end **stay**; the
relay does **not** retroactively delete them.

Any member (non-owner) entry with
`time_ms > now_ms + relay_protocol::MAX_MEMBER_FUTURE_SKEW_MS` (5 minutes) is
rejected with **400** `invalid_request`, field `entries.time`.

When a new `data` entry names a record `file` whose `blob_id` is not committed
on the relay, `log.append` answers **404** `not_found`, field `entries.file`,
and stores nothing from the batch. The relay MUST check whether each entry is
already stored (duplicate) or at/below its stream's trimmed floor **before**
rejecting with `entries.file`, so retrying an already-stored or already-trimmed
file-carrying entry succeeds as `duplicate` without requiring re-upload of a
dropped blob (which would leak an orphan blob). Whenever an append bridges a
gap and makes previously stored beyond-gap entries contiguous, the relay MUST
also revalidate that every joined pending `data` entry's `file.blob_id` is still
committed (answering 404 `entries.file` otherwise), because `blob.drop` does
not fence beyond-gap member entries. A sender that receives 404 `entries.file`
(for example after a concurrent `blob.drop`) re-uploads the missing file
blob(s) for untrimmed entries and retries `log.append` once instead of backing
off permanently; before skipping post-append blob repair for an entry already
at or below its known relay head, the sender checks whether that entry was
trimmed (`log.read` 410 `trimmed`) so untrimmed entries still repair swept
blobs while trimmed entries never upload orphans.

**`blob.put`.** Accepted for the owner, or for a key with a **`write`**
grant in force.

**`log.read` / `log.streams` / `blob.get`.** Require a grant in force for the
signing `signer`, or a **`grant#any` / `read`** in force. Meaning of
`grant#any`: **any caller with a valid request signature** may read — not
unsigned/anonymous access. There is no unsigned public path.

**Proposals on member streams.** Every reader may read every member stream,
proposals included. Nodes need them: a owner entry that incorporates or
declines a proposal cites it in `seen`, and a node holds that entry until
it has the proposal. A proposal is sealed to the owner's node key, so other
members see only that it exists, when, and its size (`cloud-api.md`,
"Proposals are sealed to the owner").

**What the relay verifies.** Two things, and no more:

- For gating: the owner signatures on `creation` and `grant`, enough to
  update the grant index.
- For a `log.trim`: the owner signature on the one `snapshot` entry the
  request names, and that the entry it stores at each position of that
  snapshot has the hash the snapshot names (see `log.trim`).

It does **not** decrypt record payloads or run full `AcceptEntry`. Both checks
decide what the relay stores or drops. Neither decides what counts.

**Readable grant metadata.** Because the relay must gate on them, grant
entries expose **grantee node key, role and `until_ms`** as signed plaintext
metadata the relay can see (not encrypted inside the payload).

**Rejected alternative:** a shared database secret for append auth —
members whose grants ended would keep it.

**Bootstrap / failover.** A new or empty relay builds the grant index by
reading the database’s logs from the `creation` entry onward and verifying
owner-signed creation/grant entries in order. A relay that trimmed grant entries
(see `log.trim`) keeps its admission state apart from the log and rebuilds from both. A failover relay rebuilds
the same way from the logs it is given (or fetches from another relay);
until creation+grants are verified, it refuses non-owner writes and
non-`grant#any` reads.

### `log.append` / `log.read` / `log.streams`

Store key `(database_id, signer, stream, seq)`; `stream` is
Hex32 (64 lowercase hex, 32 bytes in `signed_bytes`), never a UUID. Entries:
`creation`|`data`|`bundle`|`grant`|`schema`|`blob_delete`|`heads`|`relays`|`snapshot`.

Read by `signer` from `from_seq` (default 1) or opaque delivery cursor
(pagination only; never expires). A read of one device stream from a seq that a
trim dropped (see `log.trim`) answers 410 `trimmed`. Omit `stream` to receive that writer's
entries across every device; the cursor carries the device. With `stream`,
read that one device chain. Nodes run `AcceptEntry` on read (pending until
`seen` deps — and for `bundle`, a valid blob — arrive).

**`log.streams`** answers "which device streams does this writer have, and how
far does each reach?" so a node can ask once, then read each stream only from
the entry after the last one it already holds, instead of rereading every
stream from seq 1. An idle sync costs one listing and reads no entries.

Request `{ "database_id", "signer"? }` (`signer` may be omitted by the owner to list
every writer's streams, Revision 3+). Response
`{ "streams": [ { "signer"?, "stream", "head_seq", "head_entry_id" } ] }`, sorted by
`(signer, stream)` (ascending, lowercase hex; `signer` is populated on whole-database
listings). `head_seq` is the **contiguous head**:
the highest `seq` such that every sequence number from 1 up to it is
stored on that stream. **No relay refuses an entry beyond a gap**: this is the
one rule about gaps, for the reference relay and for LastDB Cloud. A stream
can hold seq 1, 2 and 5; its head is 2, and seq 5 counts only once 3 and 4 are
stored. A stream is therefore gapless up to its head by the definition of the
head, and an entry that continues the head advances it. `head_entry_id` is the entry id (the frame's SHA-256, 64 lowercase
hex) of the entry at `head_seq`. A stream whose seq 1 is not stored is not
listed. A writer with no stream gets `{ "streams": [] }`, not an error.

**Access is exactly the access of an all-devices `log.read` of the same
`signer`**, decided by the same check: the owner, a current grant, or an
`grant#any`/`read` in force may list; a caller with no grant, or whose grants
have all ended, gets 403 `forbidden`. The relay is still
a mailbox: the listing is derived from what it stores and says nothing about
whether the entries are valid.

Contract for another relay (LastDB Cloud): same route, same signed request, same
body and response; errors as in the table below (401 bad signature, 403 no
grant in force, 400 `invalid_request` for a malformed
`database_id` or `signer`, 426 protocol); the heads must be contiguous
heads as defined here, and answering must not require reading every entry.

### `log.trim`

The owner of a database, **personal or shared** (every data and schema entry
carries the namespace `sealed`), asks the relay to drop what a snapshot covers, so
the relay does not keep a history that a snapshot already holds. A shared database
has one snapshot, the owner's, and its `through` names every writer's streams: the
owner's devices and each member's proposal stream (`signer` set). The snapshot
carries the creation, the grants, the undecided proposals, the decisions and the latest
`relays` and `heads` as signed-log rows, so the log entries it covers may go.

Request `{ "database_id", "stream", "seq" }`: the snapshot stream and the
sequence number of one `snapshot` entry on it. Response
`{ "done", "entries_deleted", "released_bytes" }`: how many entries this call dropped and the length of their stored copies. The node keeps both in its account of the relay (`log-sync/<database>/cloud-usage.json`); a trim also drops the entries of the owner's other devices, so the sum is the relay's own account of what it released. The account has a start (`since_ms`) and says `complete: false` on a home that uploaded before it began: nothing is backfilled, and its totals are then only what it put since.
A call does a bounded amount of work and answers `done: false` when more is left;
the caller repeats. A repeat is safe at any point. A call that dropped entries always
says so: a failure after some entries went answers 200 with `done: false` and the counts
so far, never an error that loses them. The caller adds the counts of every 200 answer.

- **Who.** Only the owner's node key (403 `forbidden`, field `owner`).
- **What the relay trusts.** Nothing in the request but the name of the entry. It reads
  that stored entry, checks that it is a `snapshot` entry of the owner at that
  position, verifies its signature, and takes every position from its `through`
  list. The entry stored for a position must hash to the `entry_id` that the
  snapshot names, or the call fails with 400 `through` and drops nothing from that
  stream. A snapshot that names a position beyond what the relay holds fails the
  same way.
- **What goes.** For each stream in `through`: the entries from the first stored one
  up to the position. The snapshot entries before the named one. **Nothing else: a
  trim never drops a blob.** The manifest and the files of a dropped snapshot entry,
  and the files of dropped entries, go with `blob.drop`, which the node calls after
  the trim (see `blob.list` / `blob.drop`).
- **What stays.** The per-stream head (so `log.streams` is unchanged and the next
  entry in order still advances the head; the relay keeps the last dropped
  sequence number and its hash as a floor), the `creation` entry, the named snapshot and the newer ones with their
  files, and every entry after a position.
- **What may go.** On a device stream of any writer: sealed `data` and `schema`
  entries (a member's proposal is sealed `data`), log segments, and the owner's
  `grant`, `heads`, `relays` and `blob_delete` entries. On the snapshot stream: older
  `snapshot` entries. Any other entry that would go (a `bundle`) stops the call with
  403 `forbidden`, field `namespace`. A personal database holds none of the owner's
  extra kinds, so for it the rule is the one it always was.
- **The creation never goes.** A position at the creation on a stream that holds only the
  creation leaves that stream as it is: no floor, and a read from 1 still returns the
  creation. A position that would drop the creation together with later entries on its
  stream is refused with 403 `forbidden`, field `namespace`; the owner keeps the creation
  on a stream of its own.
- **Admission does not depend on the log.** A relay that drops a `grant` entry keeps
  the grant in its admission state first (the reference relay keeps the signed entry
  under `grants/<database>/`, and folds those and the grants still in the log when it
  opens; a hosted relay persists its grant index apart from trimmed log entries). A member whose grant entry went is
  admitted exactly as before, after a restart too. Grants only add, so the state is
  the union and the order does not matter.
- **Who reads behind it.** A member or owner device whose position is below a floor
  restores from the owner's snapshot (410 below), as a device of a personal database
  does.
- **A reader behind the trim.** A `log.read` of one device stream that starts at or
  below the floor answers 410 `trimmed` (field
  `from_seq`). The node does not read around it: it reports that it is behind the
  history the relay dropped and that the database must be restored into a new
  home. A read that starts above the floor, a restore from a retained snapshot, and a
  device that is already past the positions see no difference. A read of all devices
  of a writer returns the entries that are stored.
- **A late repeat of an append.** `log.append` of an entry at or below a stream's floor is
  answered as a duplicate and stored nowhere, and not charged: the floor check is atomic with
  the write (the entry is never persisted below the floor). The entry was on the
  relay, because a floor is only set from stored entries. A read there is 410 whether or not
  an item exists.
- **Billing (LastDB Cloud).** The accounted stored-bytes balance of the owner goes down atomically
  by the stored length of exactly the entries deleted, in the same step
  as each delete, so a repeated or concurrent call subtracts nothing twice.
- **Old nodes.** A node that never calls it leaves the relay as it was.

The node calls it after each snapshot it publishes, naming **that snapshot**, so the
relay keeps one snapshot with everything after its positions. A device that has not
read up to those positions when the snapshot is named is behind the trim. See
`signed-log-on-local-machinery.md`, sections 14 and 16.

### Log segments

A segment contains consecutive signed data entries from a single device
stream. The relay stores one reference to the segment. Its bytes are the
`LDBSEG01` magic followed by length-prefixed frames from
`relay_protocol::encode_segment`. The signed payloads are already sealed.

The configured hosted relay handles personal, organization and shared databases.
The node sends snapshots, manifests and per-stream log segments to
`/relay/v5/log/put` with the existing `BlobPutRequest` and `BlobPutAnswer`
types. Both begin and commit are signed for that path. A begin returns a
presigned R2 PUT or confirms an existing digest. The node confirms the
upload, then uses `log.append` to publish the signed snapshot entry or
segment reference. Attachments continue through `blob.put`. The relay
retains the original object binding on a retry.

Direct and proposal data are grouped separately. Grants, creation and
decisions keep their individual admission checks. Explicit local relays
retain owner segments and inline member entries.

**`log.append` of a segment.** The body carries `segment` in place of `entries`:

```json
{
  "database_id": "<hex64>",
  "segment": {
    "stream": "<hex64>",
    "first_seq": 101,
    "last_seq": 190,
    "last_entry_id": "<hex64 entry id of entry 190>",
    "blob_id": "<hex64 of the blob>",
    "bytes": 3964021
  }
}
```

The writer is the caller's node key. An append holds exactly one of `entries`
and `segment`. A missing, null or extra payload returns 400 `invalid_request`
with field `body`. The answer is the answer of an entry append, counted
in entries: `{ "stored": last_seq - first_seq + 1 }`, with `"duplicate": true` for a
repeat.

- **Who.** The owner can send segments. Hosted DEV also accepts member
  segments under the existing grant for each signed entry. A writer can
  publish direct data. A contributor can only upload proposals. A reader
  cannot do either. The relay checks the database, signer, stream, chain,
  bounds and grant before moving the head. A segment references at most
  46 distinct attachments so that all file checks fit in the transaction.
  Each stream keeps its own position. Proposal acceptance stays with the
  publisher.
- **Fields.** `first_seq` at least 1, `last_seq` at least `first_seq`, `last_entry_id` and
  `blob_id` 64 lowercase hex, `bytes` at least 1 and at most the relay's largest blob (400
  `invalid_request`, field `segment.<name>`). An unknown field is 400, field `body`.
- **The blob.** `blob_id` must be committed with exactly `bytes`, and not dropped (404
  `not_found`, field `segment.blob_id`). The node then uploads it again and repeats the
  append. The blob existence check is atomic with storing the segment item, so a concurrent
  `blob.drop` cannot remove the blob between the check and the item.
- **Snapshot entries stay inline.** `log.trim` and `blob.drop` read the named snapshot
  entry by its key, so the snapshot stream holds entries only. A segment there is refused
  by the trim (403, field `namespace`).
- **A repeat.** When the head of the stream is at or past `last_seq`, the append is a
  repeat: answered as a duplicate, nothing stored, nothing charged. The same holds at or
  below the floor.
- **In order only.** Otherwise the head must be exactly `first_seq - 1` (no head and
  `first_seq` 1 counts), and the floor below `first_seq`. Anything else is 409
  `conflict`, field `segment.first_seq`. A segment is never stored beyond a gap, and never
  over an entry stored beyond the gap it would fill (the same 409).
- **An inline repeat.** An inline `log.append` of an entry that a stored segment holds (at
  or below the head, or at the segment's `last_seq`) is a duplicate: nothing stored.
- **What it stores.** One item for the stream at `last_seq`, holding `first_seq`,
  `last_seq`, `last_entry_id`, `blob_id` and `bytes`, and the head moves to `last_seq` and
  `last_entry_id` in the same step. The item itself is not charged; its blob was.

The relay cannot hash entries it does not hold, so `last_entry_id` is the owner's
statement, as the blob's content is. A reader checks both (below). A false statement can
only damage the owner's own database.

**`log.read`.** Every item of `entries` is tagged by `kind`: an entry is
`{"kind": "entry", "entry": "<frame>"}`, and a stored segment appears in its place in the
stream as:

```json
{
  "kind": "segment",
  "segment": {
    "signer": "<hex64>", "stream": "<hex64>",
    "first_seq": 101, "last_seq": 190, "last_entry_id": "<hex64>",
    "blob_id": "<hex64>", "bytes": 3964021,
    "url": "<presigned GET>", "headers": {}, "expires_at_ms": 1764000000000
  }
}
```

`url`, `headers` and `expires_at_ms` are the answer `blob.get` gives for that digest (if
the segment's blob is missing, `log.read` answers 404 `not_found`, field `segment.blob_id`).
A segment counts as one item toward `limit`. A reader skips an item of a `kind` it does not
know: the node ends the page before it, with no cursor, so that stream reads as ending there
until a build that knows the kind reads on. A read from `from_seq` starts with the segment
that holds `from_seq` when one does, so the first segment of a page can start below
`from_seq`; later items continue it without a gap. A cursor after a segment names
`last_seq + 1`.

The reader rejects a segment with `bytes == 0` or above 16 MiB (`MAX_SEGMENT_BYTES`), a blob
that does not start with the 8-byte magic `LDBSEG01` (`relay_protocol::SEGMENT_MAGIC`), or a
frame in it above 1 MiB (`MAX_SEGMENT_FRAME_BYTES`), fetches
up to 8 segments of a page concurrently, downloads the blob, checks its SHA-256 and length,
and checks that it holds exactly the entries `first_seq` through `last_seq` of that stream, in
order, and that the hash of the last is `last_entry_id`. A mismatch is an error, as a bad entry
is. It then takes the entries from `from_seq` on and checks them like entries read inline
(signature, chain).

**`log.trim`.** A segment is dropped whole. For a stream position `p`, the trim drops every
stored item whose last sequence number is at or below `p`: entries, and segments whose
`last_seq` is at or below `p`. The floor becomes the last sequence number and hash of the
last item it dropped. The hash the snapshot names is checked against the item that ends at
`p`; when `p` falls inside a segment, that segment stays, no hash is checked for it, and the
floor stops at the item before it. A segment is a sealed item: it may go wherever a sealed
`data` entry may. `entries_deleted` counts the entries the dropped segments held;
`released_bytes` counts only inline entries, because a segment's bytes are its blob's.

**`blob.drop`.** A segment's blob is needed while its item is stored. The node reads the
items after the newest snapshot and names their blobs as needed, like the files their
entries name. Only a published snapshot covering the whole segment permits retirement of its blob.

### The `snapshot` entry

A `snapshot` entry names a checkpoint of a database: the native files of the
owner's store at one write boundary, and the stream positions they hold. A
node that installs the files reads each stream after its position instead of
from the first entry. The relay stores the entry like any owner entry and
reads nothing in it. The files and the manifest are blobs (`blob.put` before
the entry is appended).

- **Label:** `log.snapshot`.
- **Who may sign it:** the owner only (`is_owner_kind`), like `heads`. Every database
  puts its snapshot entries on the fixed snapshot stream (`mutation_log::SNAPSHOT_STREAM`: 31
  zero bytes and `0x01`), so every device of the owner signs snapshots on the one stream and no
  data entry shares it.
- **Body** (after the common header of a frame): `manifest_blob_id` (32 bytes, the SHA-256 of the
  manifest blob), `manifest_bytes` (8 bytes, its length, at most `relay_protocol::MANIFEST_LIMIT`,
  16 MiB), a two-byte count (at most 1024) and that many positions, strictly ascending by
  `(signer, stream)`: `signer(32) ‖ stream(32) ‖ seq(8) ‖ entry id(32) ‖ time(8)`, the last entry
  of each stream that the snapshot holds, its id, and its order value.
- **Signed bytes:** the frame (`contracts/mutation_log/src/frame.rs`, `frame_body.rs`). All
  integers big-endian; the entry id is SHA-256 of the frame, as for every label.
- **Order value:** the normal rule, and above every `time` in `through`. A
  personal snapshot entry cites only the creation in `seen`.
- **The manifest** is `relay_protocol::SnapshotManifest`. It lists the version, upload ID
  and one path, length and SHA-256 digest per object. Version 1 installs the native
  record and file stores. Version 2 installs the record store and reconstructs
  the file store from separately uploaded attachments. An old reader must refuse
  version 2 before installing anything.
- **File references.** A write sends the encrypted attachment through the file route before
  publishing the mutation that names its digest. A version 2 snapshot lists each
  distinct attachment as `attachments/data/<ordinal>` so cleanup can retain it after
  the log is trimmed. An encrypted `attachments/index` binds each native file row to
  its expected digest, attachment digest and length and, for a log upload, the original
  signer, stream and sequence. It contains no local file paths. The reader checks that
  the index accounts for exactly the listed attachments and verifies each reconstructed
  value before installing the database. Files predating sync or lacking a usable upload
  are sent once as encrypted file rows through the same file route. A confirmed
  absence on disk and in storage marks just that file as missing. The snapshot can
  proceed. An inconclusive storage error still stops publication. When the original
  returns, a signed repair binds the encrypted upload to that file version without
  rewriting the other fields or reviving a deleted record. LastDB can retire a
  covered private copy after checking live references, independently of Lambda's
  removal of the cloud copy. Before trimming, the owner reads the encrypted
  index back, checks its digest, opens it and verifies the file paths, lengths
  and exact attachment references. The owner collects replacement evidence
  across consecutive signed snapshots before trimming their entries.
  On a changed retry, an optional encrypted file at `recovery/replaced-v1`
  records previously missing snapshot objects now present at the expected
  digest and length. The signed manifest binds that file. An owner device
  reads it only when replacing this snapshot, verifies the database and
  stream positions and protects the newest files and subsequent writes.
  File attachments stay outside this list.
  The existing signed snapshot entry, blob routes
  and database permissions stay unchanged.
- **A relay must:** accept the kind from the owner, derive the stream head
  from it like any entry, and accept `blob.put` of the files. An entry parser that
  refuses unknown kinds (a 400 on `entries.kind`) must learn this kind, and a
  parser that deserializes each entry into `mutation_log::SignedEntry` must be
  built against a `mutation_log` that has `SignedEntry::Snapshot`.
- **Blob size.** One native file is one blob. The protocol sets no cap. Run files
  grow as the store compacts, and the node moves each file in one `blob.put` and
  one `blob.get`, streamed. A failed upload restarts that file. A failed download
  continues from the bytes it has (see "Continuing a download" below).

### No `lease` kind

There is no `lease` entry (decision D9 of the LastDB Cloud design).
An entry whose `kind` is `lease` does not decode as a `mutation_log::SignedEntry`,
so a relay or a node that decodes entries refuses it (`log.append` answers 400
for the batch). Direct member writes follow owner-signed `write` grants
(revision 7): a member holding `write` publishes `data` entries with
`stream = direct` on its own stream citing that grant, whereas a member holding
only `submit` or `read` (or no grant) is refused `stream = direct` (403
`forbidden`), and a member's `bundle` entry is always refused (403 `forbidden`).
A `submit` member signs proposals (`stream = proposal`), which change records
only once the owner incorporates them. (Note: `SignedEntry::Bundle` remains
in `contracts/mutation_log` for wire-decoding compatibility, while current nodes
upload native `snapshot` entries and `relay_protocol` log segments rather than
emitting `bundle` entries.)

### `blob.put` / `blob.get`

On begin, the node sends the optional HTTP preference
`x-lastdb-blob-placement: recovery` for snapshot files, manifests and mutation
segments. Ordinary record files omit it. This is an untrusted placement hint
outside the signed request, never a provider address, credential, access rule or
retention decision. Ignoring or stripping it is safe. The same grant, digest,
quota, verification and cleanup rules apply. A committed object keeps its
location, including when another use of its digest prefers a different class.

Blob keys are scoped per `database_id`, content-addressed by sha256 of
the stored (encrypted) bytes. Bundle writers `blob.put` the encrypted
bundle body (presigned; parallel or multipart allowed) **before**
`log.append` of the `bundle` entry. **`blob.get` returns exactly one
download path: a presigned URL** (plus headers, expiry, bytes, blob_id).
After a verified, valid `blob_delete` for that digest, get may return
`not_found`. No new endpoints for bundles.

**Large files.** The protocol sets no blob size cap (the 64 MiB bundle cap is
node-enforced), and a blob moves through the presigned URLs, so neither side
needs the whole file in memory. A client streams the file from disk to the PUT
URL and streams the GET response to disk, hashing as the bytes pass; the
reference relay does the same on its side (it hashes the upload as it writes
the staging file, and `blob.put` commit is a rename). Timeouts for such
transfers must scale with the size, not use the 30-second request timeout.

**Continuing a download.** A presigned GET may carry a `Range: bytes=<start>-` header that the
relay did not name: the client sends it to continue a download on a new connection from the
bytes it already holds, after a failed try or after it replaced a connection that was slow. A
store that serves ranges answers 206 with a `Content-Range` that starts at `<start>`. A store
that does not answers 200 with the whole blob, and the client starts the file over on that
answer. So a relay must not sign a presigned GET in a way that forbids a `Range` header, and it
loses nothing when its store ignores one. The client checks the SHA-256 of the whole file either
way. Presigned GET URLs permit `Range` headers, and the reference relay serves this one form of
range. The relay probe asks for a range on every run and reports the answer (`range_get`). The
rule that replaces a slow connection is the client's (`relay_transfer`,
`SLOW_FLOOR_BYTES_PER_SECOND`): under 2 MiB a second over 5 seconds, at most twice in a download,
and not again once a fresh connection was no faster. An upload cannot continue, so the client
replaces an upload connection only when it is that slow in its first 5 seconds, and sends the
blob again to the same presigned PUT; a relay's store must take a second PUT to an upload URL
whose first PUT was abandoned, as it must after a connection that closed.

**Attachment filenames.** On both hosted relays the signed
`blob.put` begin and commit can include the same optional `X-LastDB-File-Name` header. This
64-character lowercase hex string identifies the attachment version privately.
The client derives it from the database, original signed write, schema and
complete record key. No local path goes to the relay. Each retry can occupy a
separate upload directory while keeping the same filename. The relay rejects
a different name for an existing named upload. The independent `blob_id`
remains the SHA-256 of the exact encrypted bytes. A snapshot carries the name
inside its encrypted attachment index. Cloud logs and snapshots omit the header.

Earlier snapshots can reuse an unnamed upload for records with identical
file bytes. For these entries an exact versioned path in the authenticated
index selects the file. The upload position tells the reader how to open the
bytes. The reader verifies the result against the current record before use.
Named uploads retain the original signed position for each file version.

For a named upload, the signer appends exactly
`\nX-LastDB-File-Name:<64 lowercase hex characters>` to the message after the
nonce on each request. Both sides use the canonical header spelling in that line.
Adding, removing or changing the header invalidates the signature. With no header
the signed message stays identical. Both forms use the same JSON body.

**Who verifies the upload.** The relay does not read a large upload to check it. The
`blob.put` begin answer names the presigned PUT in `upload` with `headers` that include
`x-amz-checksum-sha256`, the base64 (standard alphabet, padded) of the 32 bytes of the blob's
SHA-256. The client sends exactly the headers returned, except that it sets `content-length`
itself (a returned `content-length` equals the `bytes` it declared and must not be sent twice).
The object store, or the reference relay, refuses a body of another length or digest with HTTP
400 and refuses a request that leaves the header out. The commit step confirms the length and
the recorded checksum and reads no object bytes. The signed log entry still names the blob by
its SHA-256 only, never by a URL, and a blob the relay already holds answers begin with HTTP 200
and no `upload`. The hosted object store enforces the signed checksum header on a presigned
single PUT and returns it on head checks.

**A relay's limit on one blob.** A relay may refuse a blob that is larger than it accepts. It
answers the `blob.put` begin (before any upload) with HTTP 400, code `invalid_request`, field
`bytes`. The LastDB Cloud relay does this for a blob over 5 000 000 000 bytes (one presigned single PUT;
a larger object would need multipart, which the protocol does not define). A relay that sets a limit does not
have to name it. The reference relay has no limit by default; `reference_relay --max-blob-bytes N`
sets one and gives the same answer, so a client can be proved against it. A client that meets
this answer for a file with a length above zero must not retry in a tight loop, and must say
which file and how large it is. The node does this for snapshot files (see
`signed-log-on-local-machinery.md`, section 12) and does not split a file.

### `blob.list` / `blob.drop`

Only the owner's node requests file retirement during ordinary sync. After publishing
a snapshot, it verifies the new manifest and the entries after each covered position.
Before trimming it records which files belonged to the previous snapshot or to the
signed entries covered by the new one, including verified cleanup receipts
for interrupted snapshot uploads. It excludes files still needed by the new
snapshot, later entries and segments that cross the boundary. If a stream cannot be
read safely, the node leaves the files in place. A listing alone never authorizes
deletion. An interrupted operation can leave files behind when the signed history
needed to prove coverage is no longer available.

**`blob.list`.** Request `{ "database_id", "after"? }`, from any node that may read
the database. Response `{ "blobs": [{ "blob_id", "bytes" }], "next"? }`: the committed
blobs, ascending by digest, at most 1,000 in a page. `next` is present when more
follow; pass it as `after`. This listing is the truth for "is this file on the
relay": the node uploads a snapshot file only when the listing lacks its digest and
length. After uploading the manifest, the node checks every listed file and the
manifest before publishing the signed snapshot. It checks again after publication
for compatibility with older relays.

**`blob.drop`.** Request

```json
{
  "database_id": "<hex64>",
  "snapshot": {"stream": "<hex64>", "seq": 7},
  "heads": [{"stream": "<hex64>", "seq": 99987}],
  "blob_id": ["<hex64>", "..."]
}
```

- **Who.** Only the owner of the database, personal or shared, like `log.trim`
  (403 `forbidden`).
- **`snapshot`** names the head of the owner's snapshot stream. The relay reads
  that stored entry, checks its signature and kind, and refuses the call when a listed
  digest is the manifest that entry names (400 `invalid_request`, field `blob_id`).
- **`heads`** are the stream heads the node saw when it computed the list: every
  stream of the owner that `log.streams` listed (the snapshot stream not among
  them), plus — when any `write` grant exists in the database — every published member
  stream (`signer` set). At most `relay_protocol::MAX_DROP_HEADS` (1024 on
  revision 8+, `Feature::ExpandedDropHeads`; `relay_protocol::LEGACY_MAX_DROP_HEADS`
  = 32 on relays announcing revision 7 or earlier), each
  stream once, each at an entry (`seq >= 1`, 400 field `heads` otherwise). The
  list is empty only when no other fenced stream exists. When no `write` grant exists
  (personal databases, or shared databases with only `read` / `submit` grants), only the
  owner's own streams are fenced: member proposal streams are neither read nor
  fenced by a sweep, and a `StreamPosition` with `signer` set is validated for form
  only. When any `write` grant exists (`GrantState::has_writer`),
  `BlobDropRequest::fenced_for(&owner, true)` fences both the owner's streams
  and the listed member streams.
- **`blob_id`**: 1 to 25 digests, each once (400 field `blob_id` otherwise).
- **One step.** The relay reads the head of the snapshot stream and of each fenced
  stream once. No head or another head than named answers **HTTP 409, code `heads`**,
  field `snapshot` for the snapshot stream and `heads` for a listed one, and nothing is
  dropped. For **owner** streams, an entry stored above the head (an entry beyond a
  gap, which a reader of the stream cannot see and which may name a file) or any unnamed
  owner stream (including a stream with `seq == 0` and only pending gapped entries)
  also answers 409 `heads` (field `heads`). For **member** streams (when fenced), only
  contiguous heads (`head_seq > 0`) are fenced: entries beyond a gap and `seq == 0`
  member streams with only pending gapped entries are ignored so a single gapped member
  stream cannot DoS the sweep with permanent 409 `heads` (an unnamed member stream
  with `head_seq > 0` still answers 409 `heads`). Then, in one atomic step: every fenced
  stream is still as read (its head, plus the beyond-gap count for owner streams),
  each blob record that exists is deleted with its pending record, and the summed bytes
  are released from the owner's stored bytes once. A digest with no committed record
  is counted as `absent`, is not an error, and its pending record is left alone.
- **After the step** the relay deletes the stored objects for good (every version; a
  hide marker is insufficient). A hosted relay records the precise keys in
  the same transaction as the drop. It attempts deletion immediately, then
  retries after outstanding upload permissions and in-flight transfers have
  had time to expire. Released bytes stay off the owner's bill.
- Response `{ "dropped", "released_bytes", "absent" }`.

**Why the heads are a condition.** A device can publish a log while another
one is preparing to retire files. The relay refuses a stale request when a
stream moves or a new stream appears. An append pins its segment until a
snapshot covers it. LastDB verifies the files before publishing the snapshot.
The relay can reject publication if another device removed files during that
check. The node must then verify the inventory again.

**Counting what a drop released.** One call is one step, so a client that asks again
after a lost answer gets `absent` for the digests its first try dropped. The node
does not count from such an answer: it counts a digest it named as released when the
next `blob.list` no longer has it, with the length the earlier listing gave.

**`blob.put` and the pending record.** A relay that keeps a record of an upload that
began keeps it from begin to commit only: begin writes it only while the digest is not
committed, and the commit deletes it in the same step that records the blob.
When a retry replaces a pending upload with a new storage key, the hosted relay
records the old key for cleanup in the same step. The old key must be detached
from both pending and committed records before deletion. A listing alone
never authorizes deletion.

**The reference relay** serves both routes with the same answers. It keeps no stored
bytes counter. A drop holds the lock that `log.append` holds for its whole call, so
the comparison of the heads and the deletes are one step. It deletes the stored file
of a digest when no other database owns that digest.

**Dedupe:** encryption with the db key plus a per-blob nonce means
identical plaintext yields different digests — no cross-entry digest
dedupe and no refcount. A `blob_delete` for a digest still referenced by
an accepted `bundle` (or other entry) is invalid; nodes ignore it.

### `database.reset`

`POST /relay/v5/database/reset` with
`{database_id, heads}` erases everything a relay holds of one personal database and
keeps no tombstone, so the next `creation` of the same id is a first creation. It exists for a
home copied across a home format change (`lastdb home`): the copy keeps the node identity
and the database id, and the old home's streams on the relay would refuse its first
snapshot. The node calls it only for `lastdb cloud snapshot --erase-old-backup`, and
only as the first step of a first snapshot.

- The form is `DatabaseResetRequest::check`: a 64-hex id, at most `MAX_RESET_HEADS`
  heads, each a owner stream (no `signer`), a hex device, `seq > 0`, no
  device twice. Otherwise **400** `invalid_request`.
- The permission and the fence are `reset_permits`, which both relays call. A database
  with no owner record and no named heads answers `done: true` with nothing erased.
  Only the owner may reset (**403** `signer`). A database where another key holds a
  stream, or where any grant names another key or `any`, is refused (**403**
  `database_id`): a shared database is never reset. Every stream the relay holds must be
  named at exactly its contiguous head; another head, or an unnamed stream, is **409**
  `heads`. A named stream the relay no longer holds is accepted, so a repeat continues.
- The erase order is fixed: stored files and blob records, then entries, segments,
  floors and grants, then the stream heads, and the owner record last. A relay that
  stops at its work limit answers `done: false` with the counts so far, and the node
  repeats the same request.
- The answer is `{done, entries_deleted, blobs_deleted, released_bytes}`.

### `log.changed`

`POST /relay/v5/log/changed` with
`{database_id, databases}` answers one version for each of up to `MAX_CHANGED_DATABASES`
(64) databases in one signed request, so a node that holds several databases (a phone with
Family and Friends) asks once which of them moved instead of running a turn for each.

- The form is `LogChangedRequest::check`: `databases` is 1 to 64 distinct 64-hex ids and
  starts with `database_id`, which the signed header names. Otherwise **400**
  `invalid_request` naming `databases`.
- Each database is gated like `log.read`: a database the caller may not read, or one the
  relay does not hold, gets no `version`, and the request still answers 200, so one database
  never fails the others and the answer does not tell the two cases apart.
- `version` is `relay_protocol::database_version` of every stream head the relay holds for
  the database: SHA-256 over sorted `<signer>:<stream>:<head_seq>:<head_entry_id>` lines. It
  changes when any stream gains an entry, and only then. Both relays call the same function.
- The answer is `{databases: [{database_id, version?}]}` in request order.
- Only the embedded node uses it (`log_sync::sync_changed`, FFI `Node::sync_changed`), and
  only on a relay that announced revision 10 on an earlier turn. A database skips its turn
  when its version equals the version before its last clean turn, it has no local work, and
  that turn ran less than five minutes ago; the full turn after five minutes renews grants
  and reads the inbox. A failed `log.changed` (an older relay, 404, a network error) skips
  nothing. The daemon loop does not use it and is unchanged.

## v3 map

| v3 | Relay |
|---|---|
| `push`/`mutations`, `fetch`/`mutations_since` | `log.*` |
| `push`/`file`, `fetch`/`file` | `blob.*` |
| `manage`/`grant` | out — `log.append` of signed grants (there is no revoke) |
| `manage`/`create` | `log.append` of signed `CreationEntry` |
| `manage`/`delete` | Erase that DB’s relay logs + blobs; id tombstoned |
| `account`/`deactivate` | Erase all owner relay data (LastDB Cloud-driven) |
| `account/*` (other) | not protocol |
| former `manage`/`access`, `retention` | **removed** |
| former `snapshot` | the `snapshot` entry and the blobs it names |

## Discovery and failover

Owner-signed `relays` entry; People bootstraps first URL. Nodes may
append and read across several relays; compare owner-signed `heads`
(and tip hashes); switch with no migration. A relay that withholds an
entry cited by `seen` or `heads` is detected when the dependency
never arrives. The `snapshot` entry plays no part in that. Equivocation pauses that stream;
recovery is a new `stream`, not a relay feature. Failover relays rebuild
the grant index from verified owner creation/grant entries in the logs (and, on a
relay that trimmed them, from the grants it kept apart).

## Sizes

The protocol limits each request and response body to 6 MiB and each stored
inline entry, including keys and metadata, to 400 KiB. The reference relay
applies the same request and response limit.

- A writer signs at most 256 KiB per frame, including the header, label and
  signature. In unpadded base64url that takes at most 349,526 bytes. The rest
  of the inline item is available for storage keys and metadata. All writers,
  including members who cannot deposit segments, use this limit.
- Readers and segment transfers keep accepting previously signed frames up
  to 1 MiB. They preserve the signed bytes and entry IDs.
- A sender sizes each `log.append` call to fit the request limit (the node caps each
  outgoing batch at `relay_protocol::BATCH_BYTES`, 2 MiB).
- A `log.read` page stops before its response would pass 6 MB and returns a cursor at
  the next entry, even when it holds fewer entries than `limit`. A reader follows the
  cursor (or the next `from_seq`) and never takes a short page as the end of a stream.
- Blob bytes move through presigned URLs and are not bound by these limits (see
  "Large files").

Until 2026-11-25 the LastDB Cloud relay refused any request body over 350,000 bytes. No
platform set that number. Once app text moved into ~44 KB entries, every full
`log.append` was refused and personal sync stopped. The rule since then: no arbitrary limits.

## Defaults

| Topic | Default |
|---|---|
| Reference relay | In `lastdb` for CI; writes one stderr line per request (route, status, entries returned by `log/read`) |
| Public `grant#any` reads | Any **signed** caller may read when `grant#any`/`read` is active |
| Relay list | Owner-signed `relays` + People |
| Log GC | Never, except product erase via delete/deactivate and `log.trim` (personal or shared; never the creation) |
| Blob GC | After valid chain `blob_delete`, product erase, or `blob.drop` (personal or shared; only files proven replaced by the published snapshot and no longer referenced) |
| Bundle blob max | 64 MiB / 10_000 changes (node-enforced) |
| Download | Presigned URL only |
| Fork recovery | New `stream` (paused stream; no resolve) |
| Accounts | LastDB Cloud: owner account for quota/billing only; grantees need none. Pure relays need no accounts. |
| Grant checks | Per-db grant index from owner creation/grant entries (spam/cost only) |
| Quota | Charged to the database’s **owner** (owner pays) |

## Errors

| HTTP | code | notes |
|---|---|---|
| 400 | `invalid_request` | arg paths, `grants.any.role` (any must be read), signatures, member entry with `time_ms > now_ms + MAX_MEMBER_FUTURE_SKEW_MS` (`entries.time`) |
| 400 | `batch_too_large` | batch caps |
| 401 | `unauthorized` | bad or missing request signature |
| 403 | `forbidden` | no current grant for this `signer` / role |
| 403 | `payment_required` | LastDB Cloud billing refuses the owner (field `payment.subscription`) |
| 404 | `not_found` | missing log/blob (incl. after `blob_delete`); `blob.put` commit of a blob not uploaded; `log.append` of a new `data` entry naming an uncommitted file blob (`entries.file`); `log.read` of a segment whose blob is gone (`segment.blob_id`); `log.trim` names no stored snapshot entry |
| 409 | `conflict` | a segment or entry out of order (`segment.first_seq`, `entries.seq`); `blob.put` commit that differs from the stored blob |
| 409 | `heads` | `blob.drop`: a stream is not as the caller named it, or the caller did not name it (field `snapshot` or `heads`); nothing was dropped, compute the list again |
| 410 | `trimmed` | `log.read` starts at an entry that `log.trim` dropped |
| 426 | `upgrade_required` | `request.protocol` |
| 429 | `rate_limited` | quota / rate limits (owner-billed) |
| 500 | `unavailable` | transient backend database or object-store failure; retry (same as 429) |

Relay grant refusals use **403** `forbidden` (spam/cost gate), not AcceptEntry. A 500
`unavailable` is not a chain conflict and is not final.

**What a client does with a refusal.** A 429 carries a `field`. A field that names a provider
(`provider.*`: `provider.dynamo` throttled, `provider.dynamo.conflict` the transaction of this
request collided with another), `log.streams.head` and `log.streams.backfill` (progress is stored,
ask again), or a read that failed (`mutation_log.read`, `quota.read`, `payment.read`,
`payment.clock`) means the same request can succeed a moment later. A field that ends in
`.configuration` and every other field, among them `quota.bytes`, is final: the client reports the
relay's message at once. A 500 `unavailable` and a 502, 503 or 504 from the gateway are retried the
same way. The node retries at most three times, after 250, 500 and 1000 ms, each cut to a random
value between half and all of it, so a call adds at most 1.75 s of waiting. The relay consumes the
`nonce` of a request it refuses, so every retry is signed again with a new nonce and time. A retried
`log.append` is a duplicate the relay already counts, and a second `blob.put` commit of the same
digest and length answers like the first.

## Contract rule

The contract is `relay_protocol::PROTOCOL` 5 under `/relay/v5/`. It is the one protocol of the
unified LastDB protocol: no earlier protocol is kept in this repository, and no module reads an
earlier form. A new route or schema can be added within the protocol. Existing routes and
schemas stay fixed, including their optional fields and error codes.

- Request types refuse fields they do not know (`deny_unknown_fields`): a relay never silently
  drops what a newer node asked for. Answers, stored rows and segment references read
  tolerantly: a reader ignores a field it does not know and skips a `log.read` item of a `kind`
  it does not know, so a later relay may add to an answer and an older node reads on
  (`decision-2026-12-14-lastdb-freeze-once-additive-only-tolerant-readers`).
- A signed entry is its frame (`contracts/mutation_log/src/frame.rs`): `format(1) ‖ signer(32) ‖
  signature(64) ‖ label ‖ 0x00 ‖ database(32) ‖ stream(32) ‖ seq(8) ‖ prev(32) ‖ time_ms(8) ‖
  needs(2) ‖ n(2) ‖ n×seen(32) ‖ body`, big-endian. `format` is `0x01`
  (`mutation_log::FRAME_FORMAT`): Ed25519 signatures, SHA-256 ids and this layout. The signature
  covers `format ‖ label ‖ 0x00 ‖ header ‖ body`. A writer signs at most 256 KiB
  (`mutation_log::MAX_AUTHORED_FRAME_BYTES`). Readers retain the 1 MiB limit
  (`mutation_log::MAX_FRAME_BYTES`). Both allow at most 64 citations (`MAX_SEEN`).
  In JSON a frame is its base64url text, without padding.
- A frame of another format is not understood: its signature and header cannot be read, so it is
  applied nowhere. A relay refuses it on deposit (400). A node that reads one (`log.read` item or
  inside a segment) stops that stream there, as at an item of an unknown kind, and asks again on
  its next turn; a build that knows the format reads on.
- The two fixed streams are closed (`mutation_log::FIXED_STREAMS`): the creation stream holds
  only `log.create` and the snapshot stream only `log.snapshot`, and only the owner signs on
  them. A frame of any other label there, known or not, is refused by every reader. The heads of
  a `log.heads` frame are ascending by stream and distinct.
  The entry id is SHA-256 of the frame. A relay and a node verify the signature over the bytes
  as received and never encode an entry again: an entry is stored, sent and hashed as the bytes
  its writer signed. A frame whose signature does not verify, or whose bytes are not exactly
  those of its label, is no entry: an append that holds one is refused with **400**.
- `needs` is a protocol feature level (u16), not a LastDB release. It is defined once, in the
  table `FEATURES` of `contracts/mutation_log/src/versions.rs`, keyed by feature: a label, or a
  later addition to what a label may carry (a flag bit, a member). A frame needs the highest
  level among the features it uses (`FrameBody::features`), so a frame that does not use a new
  flag or member needs only what it needed before. The code that signs an entry reads it from
  there and passes no number. Level 1 is the protocol as it first ships; each addition is the
  next level. A build reads every level up to its own (`THIS_LEVEL`).
- No release version is signed: the same content signed by two builds is the same bytes and has
  the same entry id. The build variable of the release name plays no part in the protocol.
- A frame whose `needs` is above the level of the reader is read exactly as a frame of a label
  the reader does not know, even when the reader knows the label (`mutation_log::read_frame`
  gives `NotUnderstood`): the signature and the chain link are checked, the frame is kept,
  nothing of it is applied, and a node pauses at it by the rules below. The upgrade message names
  the level: "needs protocol level 2; this LastDB reads up to level 1".
- A request is signed by the same rule under the label `cloud.request`
  (`relay_protocol::REQUEST_LABEL`): the signature covers `"cloud.request" ‖ 0x00 ‖ message`.
  The protocol number is in the path and in `X-LastDB-Relay-Protocol`; the host and the path
  are signed.
- A log segment is the 8-byte magic `LDBSEG01`, then the frames of its entries, each after its
  four-byte big-endian length (`relay_protocol::encode_segment`, `segment_frames`,
  `decode_segment`).
- The version of the contract is `relay_protocol::PROTOCOL` and nothing else. There is no
  revision within a protocol, and a relay announces none.
- A relay stores the frame its writer signed under a row that names its own version:
  `relay_protocol::StoredRow`, `{"row": 3, "entry": "<frame>"}` or `{"row": 3, "segment":
  {...}}`. No other row version is read; a field the reader does not know is ignored.

- LastDB Cloud serves everything a released node speaks. A node that names a protocol the relay
  does not serve gets 426 `upgrade_required`, holds the sync of that database and reports
  "Upgrade LastDB".
- An entry that verifies and that a node does not understand (a `needs` above its own version,
  a label, a seal wrapper byte or a content kind that a newer LastDB wrote) is not damage and is never skipped. It reads as
  `mutation_log::SignedEntry::NotUnderstood` (or, for a wrapper or a kind, as the data entry it
  is). The node checks its signature and chain link, keeps its exact frame in the row
  `signed-log:share/held/<signer>:<stream>`, and applies nothing at or after it on that stream.
  No mark is written: the wait is recomputed each turn from "the frame after the head row is one
  this build does not understand", so a build that understands it reads on from the head row
  with no repair step. On a stream of the owner the whole database is paused: nothing later of
  any stream is applied, the node publishes no snapshot and sends no trim, and the device
  refuses every local write to that database (409 `needs_upgrade`, naming what is not
  understood): record writes, proposals, decisions, grants, renewals, schema changes and files.
  It signs nothing there until a newer LastDB runs on the home; what its spool already holds is
  still sent. The refusal is derived like the wait, when the node starts and each turn, and no
  mark is written. On a member's stream only that stream waits, and local writes go on.
  `cloud_sync.databases.<id>.needs_upgrade` and `lastdb status` name what is not understood,
  and the version it needs when the frame says one (`needs_upgrade.needs`);
  local reads go on in both cases. A stream is paused only for damage: an entry of a known
  label that is not valid.
- A node keeps, for each stream it reads from the relay, the highest `needs` of the entries it
  read: the row `signed-log:share/versions/<signer>:<stream>`, 2 bytes, big-endian, written once
  a turn. `cloud_sync.databases.<id>.versions` of the owner status gives them with the highest
  level this LastDB reads (`this`), and `lastdb status` prints one line for each stream. The device's own stream
  is not in the list: what it signs carries `this`.
- A label identifies an operation. A reader cannot infer from a supported
  `needs` alone that an unknown operation leaves records, ownership and grants
  unchanged. Writers add optional metadata as non-critical fields on a known
  operation. Readers keep the original signed bytes and continue replay.
- A node reads `version`, `kind` and `crit` of sealed content before any other member
  (`disk_format::dto_store::AcceptedBodyRow`). A body version above its own, a content kind it
  does not know, or a name in `crit` that it does not read is not understood, exactly as a
  label: the entry is kept and its stream waits. Any other member of sealed content that a node
  does not know is read past, and the entry is applied. The member stays in the signed frame,
  whose exact bytes every holder keeps and passes on. A writer lists a new member in `crit`
  when applying the body without it would be wrong.
- A relay keeps what it does not understand. A frame of a kind the relay does not know (a label
  a newer LastDB wrote) is stored and served as its exact bytes, and counts in the heads like
  any entry, when its signature verifies, its place in the stream is in order, and its signer
  may write direct entries: the owner, or a member whose grant in force is `write`
  (`mutation_log::admit`). A frame of a known label whose `needs` is above the relay's level is
  the same case. A signer with no `write` grant is refused (403 `role`). Every cap
  and quota applies as for a direct entry. Older devices read the frame from the relay and
  pause at it, so a relay that refused it would hide the pause.
- A trim drops an entry of a kind the relay does not know by the rule of the entries it knows
  (`relay_protocol::trim_permits`): only the owner trims, only with a snapshot entry the relay
  accepts, and only up to the position of the stream that the snapshot names. So such an entry
  goes only with a trim whose position is at or after it. On the snapshot stream only snapshot
  entries go: an entry the relay reads, or a frame labelled `log.snapshot` whose `needs` is above
  the relay (the label is in the clear header). A trim of the snapshot stream drops only the
  entries before the snapshot entry it names, which the relay accepts, so a snapshot the relay
  cannot read goes only when a later one it reads supersedes it. A frame of any other label on
  the snapshot stream stays.
- The frame layouts have committed vectors, `contracts/mutation_log/vectors/`: a frame of every
  label, its entry id and the database id. The `contracts` job regenerates them
  (`protocol-vectors`) and fails when the committed files differ.
- `ci-required` job `contracts` regenerates `contracts/snapshots/lastdb-cloud-relay.openapi.json`
  and fails when the committed file differs. Within one `PROTOCOL` what exists in that document
  never changes; a change to a route or type that exists, or a removal, requires a higher `PROTOCOL`
  (`contracts/relay_protocol/src/lib.rs`) in the same PR. A new route or type is an addition. There
  is no breaking-change label.
- LastDB Cloud builds its relay from the same crates through its `fold/` submodule (`contracts/relay_protocol`
  and `contracts/mutation_log`), so the relay it deploys carries the contract of that `fold/` commit.
- The rules behind the shapes that every relay and client must apply the same way are compiled in
  `contracts/relay_protocol` and `contracts/mutation_log`; neither keeps a copy.
  - `contracts/mutation_log` defines and verifies signed entries (`SignedEntry`, `verify_creation`,
    `verify_owner_grant`, `verify_named_snapshot`).
  - `contracts/relay_protocol` defines request signing and verification (`sign_request_headers`,
    `verify_request`), protocol caps (`MAX_BATCH`, `LIST_PAGE`, `PLATFORM_PAYLOAD_MAX_BYTES`,
    `BATCH_BYTES`, `CURSOR_MAX_LEN`, `MAX_SEGMENT_BYTES`, `MAX_DROP_HEADS`, `MAX_DROP_DIGESTS`,
    `MAX_MEMBER_FUTURE_SKEW_MS`, `MAX_CHANGED_DATABASES`, `CHECKSUM_SHA256_HEADER`), `database_version`, canonical `error_fields`, request validators (`LogReadRequest::check`,
    `LogStreamsRequest::check`, `LogChangedRequest::check`, `LogTrimRequest::check`, `BlobPutRequest::check`,
    `BlobGetRequest::check`, `BlobListRequest::check`, `BlobDropRequest::check`,
    `SegmentAppend::check`), length-prefixed segment framing (`encode_segment`, `decode_segment`),
    `SnapshotManifest`, presigned URL/header validation (`presigned`), and cleanup rules
    (`trim_permits`, `trim_stop`, `trim_keeps_creation`, `BlobDropRequest::fenced`,
    `BlobDropRequest::fenced_for`).
  - A relay keeps only what depends on its store: how it reads a stream, writes a floor, batches
    deletes and releases bytes.

## CI conformance

Same scenarios as `cloud-api.md` against LastDB Cloud and the in-repo reference
relay, including failover, fork/withhold, bootstrap via bundles, restore-
from-start, the bundle few-hundred-MB under-a-minute upload/restore check,
**non-grantee append refused (403)**, and **append refused (403) once a
member's grant has ended**. Account paths LastDB Cloud-only.

### Account directory

The signed `account/databases` request lists creations owned by the signer in
ascending ID order. The account comes from the verified signing key. Neither
a shared read/write grant nor an API key makes the holder an owner. Pages
resume strictly after the last ID. A directory row is discovery metadata.
The node verifies the creation and reads the snapshot and subsequent device
streams as usual. A creation by itself is no proof that the upload finished.

Run `lastdb cloud databases --json` on a connected home. Names are local or
sealed with a per-database key derived from the owner's seed. An older backup
can appear by ID alone. Explicit restore IDs still bypass discovery. Only a
missing route on an older relay falls back to snapshot-only discovery.

Use `lastdb cloud databases --delete ID --confirm ID` to schedule permanent
removal of one cloud copy, including shared access to it. A repeat keeps the
original deadline. Use `lastdb cloud databases --cancel-delete ID` during
the 30 days before cleanup. A zero deadline means no request of that type.
Cancellation does not cure an independent payment lapse. No operation here
erases local data. After purge a retired ID cannot upload again.

# R2 mutation log files with peer gossip

Date: 2026-12-04. Status: **concrete review draft; not implemented**.
Tom chose this direction: each mutation-log file uploads to R2, then nodes
announce its existence through gossip. ExeMem handles discovery, upload/download
authorization and payments. **B2 remains the store for file blobs.** The protocol
details below are proposed for review. Merging this draft changes no running
service and does not approve implementation or a primary upgrade.

## 1. The contract

The normal path is **save locally → upload log file to R2 → publish its commit
manifest → gossip a hint naming it → fetch and apply the file**. Gossip distributes
file availability, not unarchived candidate mutations. A dedicated database
relay is optional. Every remotely visible mutation has a published cloud log.

![R2 upload first, then gossip file availability; B2 file blobs](gossip-replication.svg)

Each peer-to-peer arrow is independently gated by the sending node's check of
the recipient's current database read access.

| Component | Owns |
| --- | --- |
| LastDB node | Local durable writes, original signed entries, file batching, peer connections, verification and record semantics, snapshots and retention decisions. |
| ExeMem | Paid storage eligibility, peer discovery, scoped object URLs, metadata-only publication admission, quota and exact LastDB-authorized cleanup. It decrypts no record or proposal. |
| R2 | Mutation-log files, signed commit manifests, snapshot store packs, recovery metadata, expiring discovery contacts, and proposed cloud control records. |
| B2 | Every file-blob payload, regardless of size. R2 stores logical references and storage receipts for these bytes. |

The target log path has **no DynamoDB mutation envelopes, log index, heads,
nonce-per-poll writes, publication records or discovery contacts**. There is no
new database-wide mutable head for every file. R2 objects are the durable log
inventory; gossip supplies the usual lookup hints.

The cost changes, rather than disappears: each file still needs object writes,
publication verification and possibly Lambda calls. Batching controls that
cost. This is not a claim that an R2 object per individual mutation is cheaper.
Remote visibility now includes R2 upload/publication latency by design.

## 2. Log file and commit manifest

A source stream is `(database_id, author_node_key, device_id)`. Each log file
contains a contiguous range of **original signed envelopes from one stream**.
Entry bodies remain sealed as today; headers and signed admission metadata
remain inspectable. Peers never re-sign another author's mutations.

A file identity binds the stream, first/last sequence, preceding/terminal entry
hashes, and the digest and length of the exact log-file bytes. Use account/database-scoped
immutable keys such as:

```
logs/<author>/<device>/<first>-<last>-<digest>
commits/<author>/<device>/<first>-<last>-<digest>
```

A commit manifest is the ExeMem-signed immutable **publication proof**. It contains that identity,
the permanent R2 locator, the author's identity and operation kind, original
entry-grant and current publication-grant hashes, required B2 storage receipts,
trusted admission time, publication-contract version, issuer key id and
stable request id. Its exact signed bytes are the statement retained in a
terminal upload slot. Temporary signed URLs are not permanent locators.

Only ExeMem can create a committed manifest. Node upload credentials permit one
exact log object, never the commit prefix, snapshot selector or accounting
records. Sign and require `If-None-Match: *` on R2 creation; a plain PUT is not
an immutable upload. R2 conditional creation prevents overwriting that object. Competing
signed histories with different hashes are retained as distinct evidence;
first-write-wins at an object key does not choose a canonical mutation branch.

Proposed starting policy: close a dirty file after 250 ms or 1 MiB, whichever
comes first; an explicit sync/shutdown closes it immediately. A legal oversized
entry travels alone up to a negotiated 8 MiB cap, otherwise authoring is refused
before acknowledgment. No file is emitted while idle. These defaults require
CI qualification; no end-to-end latency bound is claimed. The implementation
must measure operations and bytes per published mutation before choosing the
production batching interval.

## 3. Upload, publish and announce

1. **Save locally.** Commit the mutation, its signature and its durable upload
   backlog in one local transaction. Local reads see the local write as today.
   Its status is saved locally until cloud publication succeeds.
2. **Prepare.** Close an exact log file. ExeMem authenticates its author, checks
   ownership or the current grant, payment and allocated capacity, and returns
   a presigned R2 PUT bound to key, length, digest and required headers. A member
   URL expires no later than its applicable grant. Only the original author
   publishes its unpublished stream; peers cache already published files.
3. **Upload.** The node sends the file directly to R2. Required encrypted file
   blobs upload directly to B2 and obtain verified storage receipts. Log upload
   success alone is not publication and does not trigger gossip.
4. **Finalize.** ExeMem verifies the exact immutable R2 file, signatures, range,
   chain shape and required B2 receipts. It rechecks the author's current role
   at trusted server time `T`. It decrypts no payload and applies no record rule.
   For bounded log files it may stream the bytes to verify their digest; an
   ETag or client-supplied checksum metadata is not assumed to prove SHA-256.
5. **Publish.** Establish durable quota/reference protection, conditionally
   create the signed commit manifest, and return its stable locator/digest.
   The manifest is the remote visibility boundary. A lost reply is reconciled
   by reading that exact manifest; retrying neither republishes different bytes
   nor charges the same allocation twice.
6. **Announce.** Each sending node checks the recipient's current database read
   eligibility from its locally verified grants before queuing and again before
   sending `HAVE_LOG(database, stream, first, last, digest, commit_locator,
   commit_digest)`. Only eligible recipients join the bounded peer set. A
   receiver fetches from R2 or an authorized peer cache and verifies the manifest
   before forwarding its hint. Every forwarding node repeats the recipient check.
7. **Verify and apply.** Verify ExeMem's publication proof plus the original
   signatures, grant history, hash chain, dependencies, schema and record rules.
   Apply records and advance the stream head atomically. Missing predecessors,
   dependencies or required blobs block the range; a later file never permits
   skipping a gap.

`T` is the admission-decision time after exact-file verification and required
storage protection, immediately before signing the publication statement.
The durable terminal slot retains that exact statement for crash recovery;
physical manifest delivery can finish later. Without a durable prior admission,
a retry chooses a fresh `T` and rechecks permission. It cannot reuse an earlier
URL, an unpersisted timestamp or a caller's authored time.

Reconciliation never resurrects a retired publication. If a prior terminal
slot's objects are missing but a verified current checkpoint covers its exact
history, return that checkpoint disposition instead of recreating the manifest
or issuing new upload URLs. Preserve the rejection boundary when compacting
old slot/account records. An expired author may reconcile only its own exact
prior request; that does not grant renewed database listing or read access.

Nodes and fresh restores trust the configured ExeMem signing root and its
authenticated historical issuer keys. A key id supplied by a peer cannot
introduce a trusted issuer. This new publication proof is an explicit
trusted-time addition to the current signed-data contract: a dishonest issuer
could defeat the real-time expiry cutoff. It cannot make an invalid signature,
unauthorized original grant or invalid record pass LastDB's checks.

## 4. Grant expiry

There are two independent grant checks. The author's current permission controls
publication of a new file. **Each sending node checks the recipient's current
read permission before disclosing a file's existence or location**, including
for previously published files. ExeMem discovery and an already-open connection
do not authorize future gossip. Section 5 defines this sender-side rule.

A writer controls its authored timestamp. A signature alone cannot distinguish
a real old offline write from a new backdated write. Publication therefore
checks permission at **ExeMem's server time**, and historical replay verifies
the resulting commit manifest. The upload URL obtained before expiry is insufficient.

For member direct entries, require a current `write` grant at publication.
For proposals, require `submit` or `write`. Require `T < until_ms`; equality is
expired. Owner-authored files use ownership, not a member grant. Canonical
verification separately checks the grant originally cited by the entry at its
signed order value. A genuine current renewal can supply publication permission
without changing the old envelope or its original cited grant.

| Situation | Required result |
| --- | --- |
| A durable admission statement records `T` before grant end | A current reader can replay the published file later, even after the author leaves. |
| URL issued before expiry; publication attempted after expiry | Refuse publication unless a genuine current grant permits the operation. Uploaded bytes alone are not admitted history. |
| Local write remains unpublished when grant ends | Keep the original local write and backlog. Show publication blocked. Do not announce, re-sign at the same sequence, skip it or silently convert it into a proposal. |
| A later applicable renewal arrives | Retry publication of the original bytes if their original canonical checks still pass. Later ranges stay blocked behind any unpublished predecessor. |
| Publication reply is lost | Retrieve the identical durable manifest by stable id, including after author expiry. This retrieves a prior admission; it does not admit a new file. |
| Recipient's database read access ends | Each sender drops queued announcements and stops new heads, ranges, hashes, mutation locations, inventory and cache responses for that recipient/database. Also stop new discovery, peer requests and cloud URL issuance. URL expiry is no later than the applicable grant end. GET requests already accepted by the provider may finish; previously transmitted information cannot be recalled. |
| Cloud is unavailable | Continue local writes within disk limits; remote visibility waits for publication. Already published files can still synchronize through peer caches. |

Grants still only add. Removing a member stops renewal; no revoke, shortened
grant or key rotation is introduced. Renewal intent alone grants nothing.
Existing direct-write and proposal permissions remain distinct. Published and
pending proposal logs retain independent positions; only the publisher opens
and settles proposals. Published proposals still do not change records
until the publisher's accepting entry exists.

Local unpublished writes can temporarily differ from remote state, as they do
before relay upload today. They remain visible and durable locally. Catch-up
and snapshot replacement must preserve them and their original stream identity.
This file model needs no separate remote provisional-record view.

## 5. Peer discovery, gossip and fetching

ExeMem stores signed expiring contact objects in R2 under a database-scoped
prefix. A contact binds node key, device id, addresses, protocol versions,
session id and expiry. ExeMem checks owner identity or a current read grant
before registration and discovery, including the normal `any read` rule.
Lambda-local memory may cache contacts but is not the shared registry.

Start with a 120-second lifetime, renewal every 60 seconds with jitter, 16
contacts per discovery response and six active peers per database. Cache signed
contacts and exchange them with peers. Periodic discovery refresh and random
peer rotation repair disconnected cliques. Registry loss causes re-registration;
cached groups can continue, while an isolated new join may have to wait.

Use a maintained authenticated P2P transport, initially libp2p QUIC plus NAT
traversal and bounded encrypted circuit forwarding. Bind the LastDB node key
to a fresh session challenge. Never expose the owner/app socket. Introductions
help discovery but do not guarantee direct reachability through every firewall.
Forwarding is transient transport, not a durable DynamoDB mailbox.

| Peer message | Meaning |
| --- | --- |
| `HAVE_LOG` | A hint naming one published commit manifest and range, sent only after this sender verifies the recipient's current read eligibility. Unpublished object existence is not advertised. |
| `HEADS` | Paged applied/available `(stream, seq, hash)` positions and known snapshot cut, used on connect and periodically to repair dropped hints. |
| `WANT_FILE` | Request a specific committed file/manifest by digest, with byte bounds. |
| `FILE` | Exact published manifest/file bytes from a cache. Verify them exactly as an R2 download. |
| `GAP` | Cache does not hold that range; use R2 inventory or the selected checkpoint. |

Authenticate a session once. For every database-scoped outbound hint or response,
the sender uses one predicate: the authenticated recipient is the database owner,
or the sender's verified grant union permits that recipient to read this database
at the sender's current trusted time. `read`, `submit` and `write` permit reading;
an active `any read` grant also applies. One expired grant does not remove access
while another applicable grant remains active. Owner access needs no grant.

Apply this predicate before enqueue and immediately before every bounded send,
including retries and reconnect replay. It covers `HAVE_LOG`, `HEADS`, hashes,
snapshot/cut hints, object locators, inventory pages and peer-cache bytes. At the
exclusive grant end, remove queued work for an ineligible recipient, including
old-file hints queued before expiry. An open socket or cached discovery contact
does not extend permission. Authorize each database independently on a shared
connection; never combine unauthorized databases into a head inventory.

These are local checks against verified publisher-signed history, not an ExeMem,
R2 or DynamoDB request per announcement. A backward wall-clock jump must not
extend access; use a trusted time anchor with monotonic elapsed time and pause
new sends when uncertainty crosses the expiry boundary. Information already
sent or in flight cannot be recalled. Session/frame replay defense and signed
file identities replace nonce writes to DynamoDB.

Renewal does not require leaking a new mutation location to an expired recipient.
An authorization-only handshake may exchange that recipient's owner-signed grant
proof, but no database heads, inventory or locators. The sender verifies the proof
against accepted publisher history, fetching missing publication evidence under
its own authorization if needed. It may also learn renewal through normal sync.
Resume announcements only after a valid current grant is verified; a recipient's
unverified assertion or renewal intent is insufficient.

Keep hints small and rate-limited. Initially compare heads every 30 seconds
with jitter, page inventories at 256 items/1 MiB, and bound dependency buffering
to 32 MiB per database. Advertised heads are hints until verified. Matching
hashes are duplicates. Freeze on two independently published, canonically
valid conflicting entries at one stream position; retain evidence and report
it. An arbitrary unpublished object cannot freeze confirmed history.
Verify a commit manifest before forwarding its hint. Hints carry stable object
ids, never bearer download URLs; resolve them only within the configured
provider/database namespace rather than fetching an arbitrary peer-supplied URL.

## 6. Catch-up and restore without a DynamoDB index

The durable inventory is the **committed-manifest R2 prefix**. ExeMem serves
fully paginated, permission-checked listing of that prefix without a DynamoDB
lookup per log. Use explicit database/author/device prefixes where known;
whole-database discovery must include every writer/device, departed members'
retained streams and the separate pending proposal history.

Listings discover files but are not an atomic database-wide snapshot. Concurrent
writers can publish between pages. Repeat inventory repair, compare peer heads
and follow dependencies; never call one listing pass globally complete.
A recovery reports an explicit verified stream vector, not "every write anywhere".

The publisher creates a causally closed snapshot with exact coverage hashes,
retained grant/publication verification roots, published state and the required
sealed pending/moderation material. R2 stores the native store packs; **all
file-blob payloads stay in B2** and are referenced by versioned receipts. Member
recovery never exposes the owner's plaintext moderation state.

Take a snapshot only from an atomic pinned store view whose materialized local
writes are all published. Wait for that local publication backlog to drain;
never snapshot a raw live-home view containing unpublished writes. Later
concurrent writes remain outside the pinned view. No snapshot cut may cross an
unpublished sequence gap, and pending local work stays separately retained.

Upload every snapshot dependency first. LastDB signs a self-contained immutable
snapshot/cut manifest. ExeMem conditionally updates the rare database snapshot
selector against its prior ETag and selected digest. Only publisher-signed
instructions may advance it. A stale device cannot replace a newer/incomparable
cut or overwrite another device's progress. Ordinary log publication never
updates this selector or one shared `latest.json`.

Restore starts from the recovery identity or signed database invitation and
ExeMem's registered database locator. Read the current uncached selector,
verify/install its snapshot into a fresh home, fetch required B2 blobs, then
list and replay committed R2 ranges after each covered position. Verify every
commit manifest, B2 receipt, digest, original signature, sequence and dependency. Missing
bytes report incomplete recovery. A surviving file without its commit manifest
is not restored as published history.

Checkpoint verification anchors terminate the required old manifest/receipt
ancestry. Do not retain an infinite recursive metadata chain. An old signed
catalog alone does not establish freshness; remember previously observed
selector revisions to detect rollback. A fresh restore still trusts cloud
availability/freshness and cannot prove that no newer write was withheld.

## 7. Retention

Local retention and cloud retention have different boundaries:

- The author retains every acknowledged local mutation and exact file bytes
  until the published manifest is verified, or an exact publisher checkpoint
  is verified to cover that history. A peer's in-memory hint is not that proof.
- Once safely published, nodes may retain a bounded file cache for peer serving.
  Cache eviction is safe because R2 or the selected snapshot remains the source.
  Cache misses return `GAP`, not success.
- Cloud log deletion requires a complete publisher snapshot already published and verified
  whose coverage includes the file's **entire** sequence range with matching
  chain commitments. Keep straddling files and every required post-cut range.
- Undecided proposals and their dependencies cannot be dropped merely because
  the published records are snapshotted. Preserve the independent pending log,
  its positions and owner-only decision material.
- Identity, current checkpoint anchors, required grants, publication proofs and
  unresolved fork evidence stay until a replacement checkpoint explicitly
  preserves the information needed to verify the remaining state.

Publish the replacement snapshot/cut before deleting covered objects. A late
old range wholly below the cut is obsolete if its chain matches the checkpoint;
it is represented by that checkpoint, not a new advance. Reading a floor and
then writing another R2 key is not an atomic cross-object exclusion, so harmless
late duplicate objects may still appear and be retired on the next sweep.
Conflicting histories remain evidence rather than being hidden as duplicates.

An old `HAVE_LOG` may name a retired file. Refresh the selector and recover from
the replacement checkpoint. An in-flight restore whose old objects were
retired restarts from the newer cut, preserving acknowledged local work; it
never declares missing objects successfully restored. This chooses restartable
readers rather than an indefinite old-snapshot retention lease.

B2 reclamation requires reference protection in addition to log sequence cuts.
Before publication, acquire durable holds for every required B2 version.
Protection transfers to a retained snapshot before the referring log is retired.
The owner signs exact release/deletion instructions. ExeMem executes them;
it never decides that a database file is obsolete. The R2 control-record model
below serializes hold acquisition with physical deletion.

Start with a configurable 1 GiB local unpublished-log budget plus a host free-
space reserve. At 80%, prioritize uploads and report backlog; at 95%, refuse
new authoring before acknowledgment. Reserve bytes for progress/cleanup and
check a write's exact size before admission. Cache eviction may free published
copies; never silently delete the only unpublished copy to meet a cap.

## 8. Payments and the DynamoDB-free target

R2 strong conditional writes provide durable control records; Lambdas remain
stateless request handlers. A read/check/write across different keys is not a
transaction. Each shared decision below has a named single-key CAS authority.
Use the uncached S3/Workers interface, not an edge cache, for these records.

**Account eligibility and allocation.** ExeMem keeps a small R2 account record
with authenticated payment entitlement, committed capacity and allocated
capacity. Payment-provider reconciliation changes this record only on account
changes. Atomic `If-Match` allocation updates enforce
`committed + allocated <= paid quota`. A signed cached entitlement accelerates
reads; it is not itself a spendable quota counter.

The account CAS binds a stable allocation id to its database, finite slot set,
capacities and expiry before any slot authorization. Retrying returns that
allocation instead of reserving again. Settlement updates that allocation once;
committed bytes are not also left allocated. Keep transitions recoverable until
their settlement proof and stale-request rejection boundary are durably compacted.

**Bounded upload slots.** Allocate capacity in blocks, initially 64 log slots
of 1 MiB, rather than update one account counter per file. Each slot has a
never-reused id and unique R2 claim key. Conditional creation binds it to one
exact file digest, length, purpose and permanent object key. Repeating a claim
returns that identity; it cannot authorize another file. Oversized log/snapshot
or B2 uploads request an explicitly sized allocation. URL issuance and
publication check the slot, so a caller cannot multiply a signed byte allowance.

**Publication state.** A per-slot conditional state transition serializes
`claimed → published` against `claimed → abandoned`. The published terminal
state durably names the exact signed commit manifest and all B2 holds; it is
reconcilable if the manifest response/write is interrupted. ExeMem exposes
neither a manifest nor a successful publication until those protections are
established. A crash resumes the same slot; uncertain state is not refunded.
Allocations count against quota until their slots settle. Settlement is batched
and idempotent, not driven by peer-reported counters.

**B2 version holds.** Each exact B2 version has an R2 CAS record with lifecycle
`live → retiring → deleted` and an idempotent set of hold ids. Use an allocation
id as a hold so many log files can share one protection without a hot counter
update for every mutation. Acquiring a hold requires `live`; retiring requires
an owner-signed deletion plan and an empty hold set. These race on the same
ETag, so only one wins. Once retiring, new references must wait or use a new
verified B2 object version. Delete that exact version, then record completion.
A crash in retiring resumes the same deletion and never reopens it by guess.

Close an allocation by settling **every fixed allocated slot id**, including
never-claimed slots. Conditionally create abandoned tombstones at missing slot
keys so a concurrent first claim and abandonment race on the same key. Existing
claims reach published or abandoned by their own CAS. Resolve every published
terminal statement whose manifest delivery was interrupted. Only after every
slot is terminal, outstanding upload authorizations have expired and provider
operations are reconciled may holds transfer or release. Retain terminal slot
records through authorization retirement; a stale claim cannot recreate a slot.
Transfer every still-live log/snapshot reference to a replacement hold. A worker
cannot publish an abandoned slot. Reference sets are bounded; reject before
publication if a control record would exceed its
configured limit. Never decrement a bare non-idempotent reference count.

R2 limits writes to one object name to one per second. Distinct slots, contact
records and file manifests have distinct keys. Account allocations are
coalesced; repeated references reuse an existing hold; snapshots update rarely.
CAS contention/throttling retains the backlog and delays publication. Do not
claim independent writers can bypass this limit by each choosing a timer.

Expiry of a token or allocation stops new authorization; it neither erases
committed data nor refunds ambiguous uploads. Return unused capacity only
after all signed upload URLs have expired and object/slot state is reconciled.
For B2, bind one multipart upload id and exact part layout durably to its slot
before returning part URLs. Clients receive only those exact part URLs; they
cannot initiate or complete another upload or replace a whole object. ExeMem
alone completes it and records the exact resulting version. Reconcile ambiguous
completion against that identity, never by creating a replacement upload after
a timeout. Abandoned multipart bytes remain reserved until verified abort.
Qualify the one-part/small-file variant and provider integrity checks in CI
before enabling it. Reservations bound authorized storage capacity, not every
possible request charge from replaying an otherwise valid part URL.

Existing ExeMem account/B2 billing tables can remain during a staged rollout,
but that stage is **not full DynamoDB retirement**. The final target migrates
these authorities and their active reservations/holds to the R2 CAS model
before removing them. No automatic primary data conversion or payment-system
cutover is authorized by this draft. No additional always-running coordinator
is needed for the target; it does require this explicit control-state work.

## 9. Failure behavior and implementation

| Failure | Result |
| --- | --- |
| PUT succeeded, finalize did not | Object remains unpublished; local backlog stays. Reconcile or retry with current permission. |
| Commit saved, reply lost | Retrieve the same committed manifest; no new admission or double charge. |
| Gossip notification lost | Compare heads and list missing R2 manifests. |
| Peer unavailable or NAT blocks direct transport | Use another peer, bounded encrypted forwarding, or fetch R2 directly. |
| R2/ExeMem unavailable | New publication waits; local writes remain local; existing published files may travel from caches. |
| B2 dependency unavailable | Block publication/application requiring those bytes; never report complete restore. |
| Recipient read access expires while hints are queued | Drop that database's queued hints and recheck every retry; no new locations are sent until valid renewed access is verified. Other authorized databases on the connection can continue. |
| Writer grant expires | Old publication proof survives; new publication needs current author permission. This does not replace the recipient check. |
| All copies of an unpublished local file are lost | Those unpublished changes are lost. Local durability and cloud publication are separate status facts. |
| Published object retired under snapshot cut | Refresh selector and use the replacement checkpoint; do not skip an unexplained gap. |
| Account or blob CAS races | One transition wins; reread/reconcile and retry the same operation identity. |
| Host reaches budget | Refuse before acknowledgment; preserve acknowledged unpublished work. |

Implementation order is: define the file and publication-proof contracts;
add the R2 upload/finalize path and local retention; add discovery and file gossip;
add paged recovery, snapshot cuts and B2 holds; migrate account/control state
and retire the DynamoDB mutation mailbox. Keep implementation details under
review until the publication trust and metadata state machines are accepted.

Use existing CI product operations on fresh synthetic homes to prove upload →
publish → gossip → fetch → apply, missing hints, offline expiry/renewal,
backdating refusal, sender-side expiry at enqueue/send/reconnect boundaries,
grant-union and multi-database isolation, renewal without location disclosure,
duplicate/fork handling, lost replies, every slot/hold crash
boundary, concurrent cleanup/new B2 references, paginated discovery and restore
of independent published/pending logs. Measure publication latency and cloud
operations per mutation separately from hint propagation. Load stays on an
isolated local/reference backend; live cloud checks remain small and bounded.
LastDB builds and benchmarks run in CI. This documentation task changes no
runtime and supplies no live implementation proof.

Cutover needs a reviewed protocol/home-format plan. Import only an exact
verified publisher-signed baseline from the old relay into a fresh home; no
blanket publication-proof bypass for arbitrary old entries and no sequence resets.
Preserve local acknowledged work during any staged snapshot replacement.
When implementation changes CI, deployments or health/cleanup checks, update
`/Users/tomtang/code/edgevector/config/unified-failure-review.toml` in that task.
This draft adds no operational resource, schedule or monitor.

## 10. Foundations and references

Source baseline: LastDB `eda863fd87ae50c1968de066c2ff0b6ede4b4e93`.
The current running contract remains [the relay guide](relay-protocol.md) and
its canonical crates. This document describes the proposed replacement.

- [Canonical author/grant checks](../../contracts/mutation_log/src/auth.rs) and
  [current admission](../../contracts/mutation_log/src/admission.rs).
- [Current retained verification metadata](../../lastdb_node/src/log_sync/personal/cited.rs)
  and [sharing/snapshot foundations](unified-sharing.md).
- [R2 consistency, listing and conditional writes](https://developers.cloudflare.com/r2/reference/consistency/).
- [R2 presigned URLs](https://developers.cloudflare.com/r2/api/s3/presigned-urls/),
  [checksum compatibility](https://developers.cloudflare.com/r2/api/s3/api/),
  [same-object limits](https://developers.cloudflare.com/r2/platform/limits/),
  and [request pricing](https://developers.cloudflare.com/r2/pricing/).
- [B2 presigned transfers](https://www.backblaze.com/docs/cloud-storage-s3-compatible-api)
  and [billable versions](https://www.backblaze.com/docs/cloud-storage-files).
- [B2 multipart upload identity](https://www.backblaze.com/apidocs/s3-create-multipart-upload),
  [part uploads](https://www.backblaze.com/apidocs/s3-upload-part), and
  [completion](https://www.backblaze.com/apidocs/s3-complete-multipart-upload).
- [Gossip have/want exchange](https://github.com/libp2p/specs/blob/master/pubsub/gossipsub/gossipsub-v1.0.md)
  and [direct-connection establishment](https://github.com/libp2p/specs/blob/master/connections/hole-punching.md).

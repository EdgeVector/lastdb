# R2 mutation log files with peer gossip

Date: 2026-12-04. Status: **Withdrawn** on 2026-12-06.

Tom, 2026-12-06: "Let's cancel the gossip model since hole punching is hard."

Node-to-node connections are gone. Sync stays on the relay: `log.streams` head listing, then `log.read`. The text below is the withdrawn draft and is not a plan.

Tom chose this direction: each mutation-log file uploads to R2, then nodes
announce its existence through gossip. ExeMem handles discovery, upload/download
authorization and payments. **B2 remains the store for file blobs.** The protocol
details below are proposed for review. Merging this draft changes no running
service and does not approve implementation or a primary upgrade.

Step 1 now has a [versioned protocol contract draft](gossip-protocol-v1.md) and
shared `contracts/gossip_protocol` types. It makes upload ownership, lossless
counters and state transitions concrete. Uploads to R2 and B2 use service-controlled
multipart part URLs. Active readers may fetch encrypted proposal verification
envelopes; only the publisher decrypts and settles proposals.

**Discovery decision, 2026-12-04:** use a small encrypted DynamoDB bulletin
board with TTL for registration, discovery and renewal. This replaces the
earlier R2 contact registry and full DynamoDB-retirement goal. Mutation-log
announcements still travel over peer connections; R2 holds logs and recovery
data, and B2 holds file blobs. The board is reusable across apps through scoped
authorization. This backend choice does not activate a running implementation.

## 1. The contract

The normal path is **save locally → upload log file to R2 → publish its commit
manifest → gossip a hint naming it → fetch and apply the file**. Gossip
distributes file availability, not unarchived candidate mutations. A dedicated
database relay is optional. Every remotely visible mutation has a published
cloud log.

![R2 upload first, then gossip file availability; B2 file blobs](gossip-replication.svg)

Each peer-to-peer arrow is independently gated by the sending node's check of
the recipient's current database read access.

| Component | Owns |
| --- | --- |
| LastDB node | Local durable writes, original signed entries, file batching, peer connections, verification and record semantics, snapshots and retention decisions. |
| ExeMem | Paid storage eligibility, peer discovery, scoped object URLs, metadata-only publication admission, quota and exact LastDB-authorized cleanup. It decrypts no record or proposal. |
| DynamoDB | Small encrypted discovery cards and bounded discovery-related state. TTL supplies eventual cleanup; the service enforces current access and contact expiry. |
| R2 | Mutation-log files, signed commit manifests, snapshot store packs, recovery metadata, and proposed cloud control records. |
| B2 | Every file-blob payload, regardless of size. R2 stores logical references and storage receipts for these bytes. |

The target mutation path has **no DynamoDB mutation envelopes, log index,
heads, per-mutation authentication writes or publication records**. DynamoDB
registration, lookup, renewal and their authentication work belong to discovery.
There is no new database-wide mutable head for every file. R2 objects are the
durable log inventory; gossip supplies the usual lookup hints. Healthy peer
connections carry normal announcements without a board request per mutation.

The cost changes, rather than disappears: each file still needs object writes,
publication verification and possibly Lambda calls. Batching controls that
cost. This is not a claim that an R2 object per individual mutation is cheaper.
Remote visibility now includes R2 upload/publication latency by design.

## 2. Log file and commit manifest

A source stream is `(database_id, author_node_key, device_id)`. Each log file
contains a contiguous range of **original signed envelopes from one stream**.
Entry bodies remain sealed as today; headers and signed admission metadata
remain inspectable. Peers never re-sign another author's mutations.
Persist the file boundary and identity before the first upload attempt; retries
use the same bytes. A file is a transport unit, not a new database transaction.
Verify the whole file's integrity, then replay its original entries with their
existing transaction boundaries and crash-consistent stream-head updates.

A file identity binds the stream, first/last sequence, preceding/terminal entry
hashes, and the digest and length of the exact log-file bytes. Use immutable
keys scoped to the account and database, such as:

```
logs/<author>/<device>/<first>-<last>-<digest>
commits/<author>/<device>/<first>-<last>-<digest>
```

A commit manifest is the ExeMem-signed immutable **publication proof**. It
contains the file identity, permanent R2 locator, author's identity and operation
kind, original entry-grant and current publication-grant hashes, required B2
storage receipts, trusted admission time, publication-contract version, issuer
key id and stable request id. Its exact signed bytes are the statement retained
in a terminal upload slot. Temporary signed URLs are not permanent locators.

Before issuing any upload URL, conditionally bind this canonical file identity
to one active allocation/slot in a per-file R2 claim. Concurrent prepares read
the winning binding; losing reservations settle unused. Only its bound slot
can publish the exact statement at this manifest key. If an attempt is
abandoned, rebind with compare-and-swap (CAS), an update conditional on the
expected ETag, only after its terminal decision and physical cleanup are
verified and its upload authorizations have expired. A published or retired
file never gets a second admission statement. New storage attempts preserve
the original signed entries and file bytes; they do not reuse a sequence for
a new mutation.

Only ExeMem can create a committed manifest. Node upload credentials permit
exact parts of one registered upload, never whole-object completion, the commit
prefix, snapshot selector or accounting records. ExeMem requires
`If-None-Match: *` on R2 multipart completion itself, so the exact attempt cannot
overwrite an existing object. It reconciles the same upload id after reply loss.
Competing signed histories with different hashes are retained as distinct
evidence; first-write-wins at an object key does not choose a canonical mutation
branch.

Proposed starting policy: close a dirty file after 250 ms or 1 MiB, whichever
comes first; an explicit sync or shutdown closes it immediately. A valid entry
larger than the target file size travels alone, up to a negotiated 8 MiB cap.
An entry exceeding that cap is refused before acknowledgment. No file is
emitted while idle. These defaults require CI qualification; no end-to-end
latency bound is claimed. The implementation must measure operations and bytes
per published mutation before choosing the production batching interval.

## 3. Upload, publish and announce

1. **Save locally.** Commit the mutation, its signature and its durable upload
   backlog in one local transaction. Local reads see the local write as today.
   Its status is saved locally until cloud publication succeeds.
2. **Prepare.** Close an exact log file. ExeMem authenticates its author, checks
   ownership or the current grant, payment and allocated capacity, then persists
   one service-owned multipart upload and returns exact part PUT URLs bound to
   its key, layout, lengths and checksums. A member URL expires no later than
   its applicable grant. Only the original author
   publishes its unpublished stream; peers cache already published files.
3. **Upload.** The node sends the file directly to R2. Required encrypted file
   blobs upload directly to B2 and obtain verified storage receipts. Log upload
   success alone is not publication and does not trigger gossip.
4. **Finalize.** ExeMem verifies the exact immutable R2 file, signatures, range,
   chain shape and required B2 receipts. It rechecks the author's current role
   at trusted server time `T`. It decrypts no payload and applies no record rule.
   For bounded log files it may stream the bytes to verify their digest; an
   ETag or client-supplied checksum metadata is not assumed to prove SHA-256.
5. **Publish.** Establish durable quota/reference protection and win the slot's
   `claimed → published` CAS with the exact signed statement. Only then create
   the commit manifest from those bytes and return its stable locator/digest.
   If abandonment won, do not publish; if publication already won, reuse its
   exact statement. An existing manifest must match it and is never overwritten.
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
   Replay each original transaction and its stream-head update atomically.
   A crash resumes from the last durable entry rather than reapplying the file.
   Missing predecessors, dependencies or required blobs block the range; a later
   file never permits skipping a gap.

`T` is the admission-decision time after exact-file verification and required
storage protection, immediately before signing the publication statement.
The durable terminal slot retains that exact statement for crash recovery;
physical manifest delivery can finish later. Without a durable prior admission,
a retry chooses a fresh `T` and rechecks permission. It cannot reuse an earlier
URL, an unpersisted timestamp or a caller's authored time.

Reconciliation never resurrects a retired publication. If a prior terminal
slot's objects are missing and the exact retirement proof in section 7 binds
that file to a verified checkpoint, return that disposition instead of
recreating the manifest or issuing new upload URLs. Preserve the rejection
boundary when compacting old slot/account records. An expired author may
reconcile only its own exact prior request; that does not grant renewed
database listing or read access.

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
the resulting commit manifest. An upload URL obtained before expiry is
insufficient.

For member direct entries, require a current `write` grant at publication.
For proposals, require `submit` or `write`. Require `T < until_ms`; equality is
expired. Owner-authored files use ownership, not a member grant. Canonical
verification separately checks the grant originally cited by the entry at its
signed order value. A genuine current renewal can supply publication permission
without changing the old envelope or its original cited grant.

### Authorization proofs and renewal bootstrap

Transport authorization uses a bounded positive proof: the verified database
birth/owner anchor, the exact owner-signed grant envelope, and a locator-free
ExeMem attestation that this grant was published. The attestation binds the
database, owner, grant-entry digest, grantee, role, grant end and contract version.
The owner signature prevents ExeMem from inventing a role; the attestation
supplies publication evidence without exposing a log-file location. Grant
publication creates this attestation once. Verification keys have the same
authenticated distribution as other publication proofs.

For a first connection, discovery or a renewal handshake may return only the
requester's own proof, or the applicable public-read proof. It may include the
minimum grant-specific signature/verification hashes, but no mutation-file
locators, unrelated entries or database head inventory. A node can also carry
the proof in an invitation or learn it through ordinary authorized sync.
This check establishes transport eligibility only; it does not import a grant
into canonical history or bypass normal entry verification after download.

Because grants only add, one valid active proof suffices. Missing a newer grant
can deny access until supplied; it cannot invalidate an active known grant.
No authoritative current-grant index or full-history read is required per send.
ExeMem and fresh peers apply this proof rule before exposing protected paths.
Reject oversized/invalid proofs explicitly rather than treating them as access.

| Situation | Required result |
| --- | --- |
| A durable admission statement records `T` before grant end | A current reader can replay the published file later, even after the author leaves. |
| URL issued before expiry; publication attempted after expiry | Refuse publication unless a genuine current grant permits the operation. Uploaded bytes alone are not admitted history. |
| Local write remains unpublished when grant ends | Keep the original local write and backlog. Show publication blocked. Do not announce, re-sign at the same sequence, skip it or silently convert it into a proposal. |
| A later applicable renewal arrives | Retry publication of the original bytes if their original canonical checks still pass. Later ranges stay blocked behind any unpublished predecessor. |
| Publication reply is lost | Retrieve the identical durable manifest by stable id, including after author expiry. This retrieves a prior admission; it does not admit a new file. |
| Recipient's database read access ends | Each sender drops queued announcements and stops new heads, ranges, hashes, mutation locations, inventory and cache responses for that recipient/database. Also stop new discovery, peer requests and cloud URL issuance. URL expiry is no later than the applicable grant end. GET requests already accepted by the provider may finish; previously transmitted information cannot be recalled. |
| Cloud is unavailable | Continue local writes within disk limits; remote visibility waits for publication. Published files can synchronize through caches only while recipient authorization and its time bound remain valid. |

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

Proposed (2026-12-05): discovery and the contact card format are owned by
the [encrypted dynamic mailbox design](encrypted-mailbox.md). Normal gossip
spreads cards between peers; the database mailbox is only for rejoining.
It removes the separate `RegisterContact`/`DiscoverContacts` contact path.

ExeMem stores small signed, encrypted discovery cards in DynamoDB. A board is
scoped by account, board id and epoch; a card is keyed by its publisher/device
and slot. Authorization ties a LastDB board to its database. Other apps may use
separate boards, or an explicitly owner-authorized shared board. A contact binds
node key, device id, addresses, protocol versions, session id and expiry. Client
encryption protects contact contents while routing metadata remains visible to
the service. The generic envelope and adapter require later protocol integration;
the current signed contact type alone does not provide encrypted storage.

ExeMem checks owner identity or a current read grant before registration and
discovery, including the normal `any read` rule. It enforces publisher ownership,
conditional revisions, bounded cards/board membership and paginated queries by
board key. Lambda-local memory may cache contacts but is not the shared registry.

Start with a 120-second lifetime, renewal every 60 seconds with jitter, 16
contacts per discovery response and six active peers per database. Cache signed
contacts and exchange them with peers. Periodic discovery refresh and random
peer rotation repair disconnected cliques. Registry loss causes re-registration;
cached groups can continue, while an isolated new join may have to wait.
Reject expired access and omit expired contacts at response time. DynamoDB TTL
uses a numeric Unix-epoch timestamp in seconds and performs eventual cleanup,
typically within a few days; it is not an access-control timer. Preserve the
signed contact's precise expiry and current-grant checks independently. A page
filtered to zero live contacts may still have a continuation key; follow it.
[DynamoDB TTL behavior](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html).

TTL cleanup also removes a card's stored revision. Bind absolute signed expiry
and fresh writer/session generations, with conditional updates and rejection
state sufficient to prevent an older still-valid card from reappearing after
cleanup. Late expired cards remain unreadable even if an earlier write commits
late. Limit active contacts per database; reject overflow rather than silently
truncating a promised inventory. Contact expiry or deletion never authorizes
R2 log/snapshot or B2 blob deletion.

Use a maintained authenticated P2P transport, initially libp2p QUIC plus NAT
traversal and bounded encrypted circuit forwarding. Bind the LastDB node key
to a fresh session challenge. Never expose the owner/app socket. Introductions
help discovery but do not guarantee direct reachability through every firewall.
Forwarding is transient transport, not a durable DynamoDB mailbox.

| Peer message | Meaning |
| --- | --- |
| `HAVE_LOG` | A hint naming one published commit manifest and range, sent only after this sender verifies the recipient's current read eligibility. Unpublished object existence is not advertised. |
| `HEADS` | Paged contiguous **published** `(stream, seq, hash)` positions and verified published snapshot cuts. Never advertise the locally applied but unpublished tail. Applied progress is reported only within verified publication coverage. |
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
R2 or DynamoDB request per announcement. Obtain a fresh authenticated time sample
bound to a random challenge and the requesting node. An old signed publication
time is not a fresh sample and cannot initialize or reset the access clock.
Maintain a conservative current-time upper bound including response delay,
configured server-clock error, local drift and suspension. For server sample `S`,
server error bound `e`, measured round-trip `r`, suspend-inclusive elapsed time
`d` since receipt and maximum fractional clock-rate error `0 <= p < 1`, use
`upper_now = S + e + (r + d) / (1 - p)`; authorize only while
`upper_now < until_ms`. Samples with unbounded delay/error are unusable.

Piggyback refresh on discovery/control traffic; the proposed maximum sample age
is 15 minutes. After reboot, lost anchor state, an unsupported suspend clock or
unbounded uncertainty, refresh before sending protected information. A backward
wall-clock jump never resets the bound. ExeMem refuses new time samples when
its monitored clock cannot meet the configured error bound. This is not a
network call per hint; an outage can eventually pause member gossip when its
cached time evidence becomes unusable. Owner identity needs no expiring grant.
Information already sent or in flight cannot be recalled. Session/frame replay
defense and signed file identities replace nonce writes to DynamoDB.

Renewal uses the authorization-proof exchange above, without giving an expired
recipient new mutation locations. The sender validates the owner signature and
locator-free publication attestation locally, so authorization never requires
first giving the recipient a protected log location. It may also learn renewal
through normal sync. Resume announcements only after a valid current grant is
verified; a recipient's unverified assertion or renewal intent is insufficient.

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

The durable inventory is the **R2 prefix containing committed manifests**.
ExeMem serves a fully paginated, permission-checked listing of that prefix
without a DynamoDB lookup per log. Use explicit database/author/device prefixes
where known; whole-database discovery must include every writer/device, departed
members' retained streams and the separate pending proposal history.

Listings discover files but are not an atomic database-wide snapshot. Concurrent
writers can publish between pages. Repeat inventory repair, compare peer heads
and follow dependencies; never call one listing pass globally complete.
A recovery reports an explicit verified stream vector, not "every write anywhere".

Before the first snapshot, recovery replays all published streams from their
signed birth/initial positions. An absent snapshot selector is not proof of an
empty database; enumerate committed manifests and report missing birth/dependency
material explicitly. An existing-home bootstrap still needs its verified baseline.

The publisher creates a causally closed snapshot with exact coverage hashes,
retained grant/publication verification roots, published state and the required
sealed pending/moderation material. R2 stores the native store packs; **all
file-blob payloads stay in B2** and are referenced by versioned receipts. Member
recovery never exposes the owner's plaintext moderation state.

Build the snapshot from an isolated **published-state view**, using the existing
restore/replay engine without an author or capture role. Replay only verified
published files through the declared coverage vector, then pin that view. Never
copy unpublished records from the live home or change its local upload backlog.
A cut cannot cross an unpublished sequence gap. Later concurrent files remain
outside this pinned view.

Snapshot production must not wait for ordinary unpublished writes to upload:
at full quota those writes may be waiting for the very reclamation the snapshot
enables. Reserve local temporary space as well as cloud maintenance capacity
for this published-state view and its packs. It is a recovery/snapshot reader,
not a second merge implementation or a reread/check of the writer's own log
on the normal write path.

Reserve one snapshot attempt by CAS on the database's infrequently updated
snapshot selector. This record holds its monotonically increasing generation,
selected snapshot, active candidate and retired-generation boundary. Only one
candidate is active.
Give each attempt a unique R2 namespace; **never reuse R2 store packs or anchors
between snapshot generations**, even when their bytes match. B2 blobs may be
shared only through protected version holds.

Upload the candidate's dependencies, then LastDB signs a self-contained
snapshot/cut manifest. Installation, cancellation and namespace retirement all
race on that same selector ETag and expected selected digest. Only publisher-
signed instructions may make these transitions. Installation first selects
the complete candidate, then marks the previous namespace retired. Cleanup may
delete only explicitly retired namespaces or verified abandoned uploads, never
the selected or active candidate namespace. A stale/cancelled candidate cannot
be installed later. A stale device cannot replace a newer/incomparable cut.
Ordinary log publication never updates this selector or a shared latest head.

Restore starts from the recovery identity or signed database invitation and
ExeMem's registered database locator. Read the current uncached selector,
verify/install its snapshot into a fresh home, fetch required B2 blobs, then
list and replay committed R2 ranges after each covered position. Verify every
commit manifest, B2 receipt, digest, original signature, sequence and dependency.
Missing bytes report incomplete recovery. A surviving file without its commit
manifest is not restored as published history.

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
- Cloud log deletion requires a complete publisher snapshot already published
  and verified, whose coverage includes the file's **entire** sequence range
  with matching chain commitments. Keep straddling files and every required
  post-cut range.
- Undecided proposals and their dependencies cannot be dropped merely because
  the published records are snapshotted. Preserve the independent pending log,
  its positions and owner-only decision material.
- Identity, current checkpoint anchors, required grants, publication proofs and
  unresolved fork evidence stay until a replacement checkpoint explicitly
  preserves the information needed to verify the remaining state.

The owner verifies each deletion candidate against the retained canonical chain
before trimming, and signs an exact retirement disposition binding its file id,
commit-manifest digest, physical objects and replacing checkpoint. A cut's final
sequence/hash alone does not prove that an arbitrary earlier file belongs to
that chain. The disposition or an authenticated membership proof is required
to answer that an old/missing file is safely covered. Without it, return unknown
or conflict, keep local unpublished work and do not recreate or silently drop it.

Publish the replacement snapshot/cut before deleting covered objects. A late
old range wholly below the cut is a duplicate only with this exact membership
evidence. Unknown old ranges are not admitted as a new advance. Reading a floor
and then writing another R2 key is not an atomic cross-object exclusion, so
harmless late duplicate objects may still appear and be retired on the next sweep.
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

Start with a configurable 1 GiB local unpublished-log budget plus a reserve of
free space on the host, including the published-state snapshot workspace.
At 80%, prioritize uploads and report backlog; at 95%,
refuse new authoring before acknowledgment. Reserve bytes for progress/cleanup
and check a write's exact size before admission. Cache eviction may free
published copies; never silently delete the only unpublished copy to meet a cap.

## 8. Payments and mutation storage control

DynamoDB remains the discovery-board backend. The R2 authorities below govern
mutation storage and recovery; they do not move discovery contacts into R2.
Discovery cost depends on membership, registration/renewal and lookup cadence,
rather than every mutation. Keep live peer sessions and avoid board polling in
the normal mutation-announcement path; no numerical cost claim is made here.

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

Allocated capacity includes reserved maintenance headroom. Maintenance
candidates across databases reserve from this same finite account budget and
queue if no allocation is available.

Reserve cloud maintenance headroom before normal allocations can exhaust the
quota. It must cover one complete pinned replacement snapshot plus bounded
checkpoint/control work, including the transient old/new snapshot overlap.
Ordinary files cannot spend this reserve. The plan must account for the measured
native-pack footprint; if the next snapshot cannot fit, refuse further ordinary
allocations and report maintenance capacity blocked. Local free-space reserves
do not solve cloud quota exhaustion. Only one replacement candidate spends a
database's maintenance allocation at a time.

The reserve also permits a bounded owner-authorized retention log file when
deletions must be published to free real live-data capacity. This requires an
explicit owner maintenance stream, independent of ordinary unpublished
predecessors, with dependencies drawn only from the verified published view.
Its stable stream identity and durable sequence must be specified in the wire
contract before implementation. It never skips, resets or re-signs the ordinary
stream, and never automatically turns a queued user mutation into a maintenance
action. LastDB decides the exact retention action; ExeMem checks owner authority
and the same bounded reserve without decrypting its contents. This adds no
spendable quota beyond the account limit.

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
The per-file binding above ensures that one file cannot publish through two
different slots with incompatible request ids or admission times.

**Publication state.** A per-slot conditional state transition serializes
`claimed → published` against `claimed → abandoned`. The published terminal
state durably names the exact signed commit manifest and all B2 holds; it is
reconcilable if the manifest response/write is interrupted. ExeMem exposes
neither a manifest nor a successful publication until those protections are
established. A crash resumes the same slot; uncertain state is not refunded.
Allocations count against quota until their slots settle. Settlement is batched
and idempotent, not driven by peer-reported counters.

**B2 version holds.** Each exact B2 version has an R2 CAS record with lifecycle
`live → retiring → deleted` and idempotent hold states. Before any hold acquisition,
persist the slot's complete bounded B2-version plan by CAS; that plan is then
immutable and discoverable by allocation closure. Use an allocation id as a
hold so many log files can share one protection without a hot counter update
for every mutation. A hold can be created active, then transitions only
`active → released`. Releasing an absent planned hold writes a released tombstone;
a delayed worker cannot reactivate it. Acquiring a hold requires `live`; retiring
requires an owner-signed deletion plan and no active holds. These race on the same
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
Before releasing an old active hold, acquire and verify replacement holds for
every surviving reference; preferably add replacements and release the old hold
in the same B2-version CAS. Closure then visits every planned version, including
acquisitions that never completed, and records release tombstones. Compact them
only behind a rejection boundary kept in that same B2-version CAS record, so an
old allocation cannot re-add a removed hold. A separate allocation-closed flag
is not that fence. A worker cannot publish an abandoned slot. Reference sets
are bounded; reject before publication if a control record would exceed its
configured limit. Never decrement a bare non-idempotent reference count.

**Retirement credits.** After verified physical deletion, an immutable retirement
receipt names the exact object/version and a stable credit id. Account CAS
applies that credit exactly once and retains its replay-rejection proof.
Interrupted deletion/credit workers reconcile the same ids. Shared B2 bytes
are credited once per retired physical version, never once per released hold.
R2 log/snapshot/control objects use the same exact-object accounting rule.

**Bounded control retention.** Allocations use monotonically increasing account
generations. Compact only a contiguous settled prefix after its slots are terminal,
credentials have expired, physical objects are reconciled and holds are transferred
or released. Keep the retired-generation rejection boundary and settled totals in
the account CAS authority; keep the corresponding anti-reacquisition boundary in
each B2-version record. Old claim/finalize/settle requests cannot recreate compacted
generations or repeat credits. A fresh request below a stream's retained floor
needs exact prior-publication evidence; it is never treated as a new publication.

Retirement dispositions and old catalog proofs may compact behind these fences;
after compaction an unprovable old status is unknown, not a promise of coverage.
Bound active generations, contact/proof inventories and fork evidence by explicit
plan metadata budgets, counted in storage usage. Retain minimal conflicting
envelopes/proofs per frozen stream; refuse further intake before exceeding the
budget rather than deleting known unresolved evidence or truncating membership.
R2 control records require bounded reconciliation/cleanup. DynamoDB discovery
needs bounded admission and TTL cleanup, with immediate service-side expiry
filtering. Individual record size caps alone do not bound total cloud storage.

R2 limits writes to one object name to one per second. Distinct upload slots
and file manifests have distinct keys. Account allocations are
coalesced; repeated references reuse an existing hold; snapshots update rarely.
CAS contention/throttling retains the backlog and delays publication. Do not
claim independent writers can bypass this limit by each choosing a timer.
In particular a claim and terminal update of the same slot can incur that
throttle; a 250 ms file flush is not a subsecond publication guarantee.

Expiry of a token or allocation stops new authorization; it neither erases
committed data nor refunds ambiguous uploads. Return unused capacity only
after all signed upload URLs have expired and object/slot state is reconciled.
For R2 and B2, bind one multipart upload id and exact part layout durably to its slot
before returning part URLs. Clients receive only those exact part URLs; they
cannot initiate or complete another upload or replace a whole object. ExeMem
alone completes it and records the exact resulting version. Reconcile ambiguous
completion against that identity, never by creating a replacement upload after
a timeout. Abandoned multipart bytes remain reserved until verified abort.
Qualify the one-part/small-file variant and provider integrity checks in CI
before enabling it. Reservations bound authorized storage capacity, not every
possible request charge from replaying an otherwise valid part URL.

Existing ExeMem account/B2 billing tables can remain during a staged rollout.
The proposed mutation-storage target migrates those authorities and their active
reservations/holds to the R2 CAS model before removing the corresponding old
paths. The DynamoDB discovery board remains intentional; complete DynamoDB
retirement is no longer the goal. No automatic primary data conversion or
payment-system cutover is authorized by this draft. No additional always-running
coordinator is needed for the target; it does require this explicit control-state
work.

## 9. Failure behavior and implementation

| Failure | Result |
| --- | --- |
| PUT succeeded, finalize did not | Object remains unpublished; local backlog stays. Reconcile or retry with current permission. |
| Commit saved, reply lost | Retrieve the same committed manifest; no new admission or double charge. |
| Gossip notification lost | Compare heads and list missing R2 manifests. |
| Peer unavailable or NAT blocks direct transport | Use another peer, bounded encrypted forwarding, or fetch R2 directly. |
| R2/ExeMem unavailable | New publication waits; local writes remain local; published files may travel from caches only while recipient proof/time bounds remain usable. |
| B2 dependency unavailable | Block publication/application requiring those bytes; never report complete restore. |
| Recipient read access expires while hints are queued | Drop that database's queued hints and recheck every retry; no new locations are sent until valid renewed access is verified. Other authorized databases on the connection can continue. |
| Writer grant expires | Old publication proof survives; new publication needs current author permission. This does not replace the recipient check. |
| All copies of an unpublished local file are lost | Those unpublished changes are lost. Local durability and cloud publication are separate status facts. |
| Published object retired under snapshot cut | Refresh selector and use the replacement checkpoint; do not skip an unexplained gap. |
| Account or blob CAS races | One transition wins; reread/reconcile and retry the same operation identity. |
| Delayed hold acquisition after closure | A released hold tombstone or same-authority rejection boundary refuses reactivation. |
| Old status proof has been compacted | Return unknown/out-of-date and refresh the checkpoint; retain local unpublished work rather than inventing coverage. |
| Snapshot cleanup races a candidate | Unique namespaces and the shared selector CAS prevent retiring selected/candidate packs. |
| Normal cloud quota is full | Snapshot published state without waiting for the ordinary backlog; use bounded maintenance capacity and the independent owner retention stream. Block/report if required workspace or a complete replacement cannot fit. |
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
duplicate/fork handling, lost replies, every slot/hold crash boundary,
concurrent cleanup/new B2 references, paginated discovery and restore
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

Source baseline for this review: LastDB `9a16f3590da9089cb73c4eccc67de956d7a192c1`.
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

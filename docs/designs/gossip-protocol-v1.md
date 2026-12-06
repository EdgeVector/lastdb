# R2 gossip protocol 1.1 contract draft

Status: **Withdrawn** on 2026-12-06.

Tom, 2026-12-06: "Let's cancel the gossip model since hole punching is hard."

Node-to-node connections are gone. Sync stays on the relay: `log.streams` head listing, then `log.read`. The `contracts/gossip_protocol` crate is removed. The text below is the withdrawn draft and is not a wire contract.

The discovery backend
decision is DynamoDB with TTL for encrypted contact cards, while mutation files
and recovery stay in R2 and file blobs stay in B2. Generic encrypted-board
envelopes and their adapter remain later integration work; current contact types
contain signed addresses and do not themselves implement encrypted board storage.
The pure Rust types
and rules in [`contracts/gossip_protocol`](../../contracts/gossip_protocol/src/lib.rs)
are the wire authority. This page explains their use and future adapter
obligations. The [architecture review](gossip-replication.md) describes the
direction. Existing relay protocol **1.8** remains unchanged.

Tom delegated the proposal-privacy choice: preserve active readers' access to
encrypted verification envelopes; only the publisher decrypts and settles
proposals. Provider adapters, persistence and operational qualification follow
in later implementation stages. These types register no endpoint or consumer.

## Version and encoding

The independent major is `1`, revision `1`; the peer identifier is
`/lastdb/r2-gossip/1.1`. Never send this version in a legacy relay header.
Messages use the exact negotiated revision. Unsupported versions are refused
explicitly; they never select the old mutation mailbox. A later incompatible
wire or trust change requires a new major.

New identifiers reuse `mutation_log::Hex32`: 64 lowercase hex characters.
New 64-bit counters/times use `U64`: canonical JSON **decimal strings**, with no
sign, whitespace or leading zero except `"0"`. Overflow and JSON numbers are
refused. Bounded version/policy fields remain JSON integers; part numbers,
slot ordinals and attempt counters use `U64` strings. New signed
documents and requests refuse unknown fields and enum values. Original mutation
envelopes retain their existing encoding.

`Scope` binds account id, account-ledger incarnation (`account_epoch`), database
id and per-database transport epoch (`epoch`). Databases under one payer may
have different transport epochs while sharing the same paid ledger. Neither
kind of epoch is reused. Configured service identities and authenticated issuer
roots distinguish environments.

A `target_id` resolves only through a registered provider namespace for that
exact scope. A relative object key never introduces a hostname, account-wide
bucket path or credential. Shape validation alone does not prove ownership of
a cloud object; the service validates this namespace registration and receipts.

## Files and original signatures

`StreamRef` binds database, author, device and stored-log lane. Published and
pending inventories keep independent positions and retention. A new v1 canonical
device chain is permanently assigned to one lane; separate derived devices
author published and pending entries. The migration rules preserve legacy mixed
chains without changing their signed bytes.

`FileIdentity` commits to the stream, inclusive original sequence range,
preceding/terminal canonical hashes, exact file SHA-256 and byte length. Its id
is SHA-256 of `lastdb-r2-file-v1`, NUL, then RFC 8785 canonical identity JSON.
Storage retries may change an abandoned physical attempt, never this identity.

Files are UTF-8 NDJSON: one original `SignedEntry` per line, including the last
newline, without empty lines. The hard cap is 8 MiB. `encode_file` bounds its
memory writer; `decode_file` checks bytes/digest, database/author/device/lane,
sequences, original signatures and adjacent hashes. A file is a transport unit.
Replay preserves original transactions and their atomic durable head updates.

Original signatures still cover the binary `mutation_log::signed_bytes` layout
and kind domain. Their hashes and signature codecs are unchanged. At publication,
`admission::authorize_file_publication` uses canonical
`admit(Operation::Deposit(entry))` for every actual envelope and verified grants
at the service's admission-time upper bound. The explicit v1 member future-order
guard also refuses member data more than five minutes ahead of that bound.
The owner-only legacy segment
operation does not define member-file admission. Original grant-at-order checks,
causal dependencies, decryption and record rules remain node-side.

## New signed statements

`Signed<T>` carries `protocol`, `revision`, `key_id`, `body` and `signature`.
Each payload has its own fixed `StatementBody::DOMAIN`. Signing input is:

```
UTF8(T::DOMAIN) || 0x00 || JCS({protocol, revision, key_id, body})
```

Signatures are strict Ed25519, base64url without padding, 86 characters. `key_id`
is SHA-256 of an already authenticated verification key, never a new trust root.
The statement digest hashes the signing input followed by its raw signature.
New JCS bodies contain no original `SignedEntry` JSON; original envelopes travel
beside their canonical hash commitments so their u64 fields retain full precision.

`canonical_bytes()` produces the full RFC 8785 envelope, including the encoded
signature. A stored object's SHA-256 and length commit to those bytes, separately
from the domain-separated statement digest. Control documents have a 1 MiB cap.
Runtime adapters enforce the raw cap before deserialization and the shared
per-vector caps before processing.

`verify` establishes the configured-key signature and self-contained bindings.
Callers must also check expected scope, issuer class, active profile, permission
and physical evidence. A shape check or digest is not storage proof. Owner keys
come from verified birth; ExeMem roots and historical keys come from authenticated
deployment configuration. ExeMem never asserts decrypted record validity or
decides which database objects are obsolete.

## Control requests and replies

`api::ControlRequest` defines allocation, allocation lookup, upload preparation,
part authorization, finalization, exact-request reconciliation, inventory,
publication lookup, reference-bound reads and contact registration/discovery.
The signed body binds scope, subject, birth, grant-attestation hashes, operation
and a deadline. Original birth/grant envelopes travel outside its JCS body.

The request id is SHA-256 of `lastdb-r2-control-request-id-v1`, NUL and canonical
request-body JSON with `request_id` set to the all-zero value. Its 60-second
maximum validity is checked against the service's current upper-time bound.
Changing a deadline changes the id, so an old compacted request cannot be made
fresh under its old identity. Retry identical signed bytes within the window;
afterwards sign a new lookup/reconciliation request for the same durable
allocation, slot or file. An unknown/compacted result never means no operation
occurred and never automatically allocates again.

Durable upload-intent ids remain distinct from these short-lived envelope ids.
Allocation/slot state records retain the authenticated creator. Lookup and
reconciliation bind that creator; the service also checks current permission
for any new operation. Replies bind the exact signed request digest, scope and
subject. Successful prepare replies must return the exact requested intent.
Signed control requests and temporary credentials travel only over the
authenticated confidential service channel, never through gossip or public logs.
Idempotency receipts remain until all bound request deadlines have expired;
generation/terminal fences preserve rejection after compaction.

`ReadEvidence` binds an exact object to a verified publication or snapshot.
Knowing an object key plus a read grant is insufficient. Snapshot leaf reads
require a verified inventory membership proof; owner-state roots additionally
require the verified publisher identity. Upload replies contain only exact
registered multipart-part credentials. All URL leases end no later than their
applicable current grant and slot allowance.

## Grant proof and expiry

`AuthorizationProof` carries original birth/grant envelopes beside signed
`GrantPublication`. The locator-free attestation binds scope, owner, canonical
birth/grant hashes, grantee, role, exclusive grant end and publication digest.
Verification checks original signatures, every field/hash binding and the
configured ExeMem key. This proves transport eligibility without importing a
grant into canonical history. Grants only add; one active proof of the required
permission suffices.
Owner identity, grant union and public `any read` retain canonical semantics.

Every sender calls `authorize_recipient` before enqueue and immediately before
each bounded send/response/retry/reconnect/forward. This covers heads, hashes,
inventory, snapshot hints, file locations and cache bytes. At the exclusive end,
drop queued disclosures for that recipient/database. Evaluate each database
independently. Connections, discovery contacts and renewal intent extend nothing.
Already delivered information cannot be recalled.

Author publication permission is separate. A URL obtained before expiry proves
no admission. A genuine applicable renewal permits retry of original bytes if
their original canonical checks pass. Otherwise keep the local backlog and show
publication blocked. The new trusted-time proof is an explicit trust addition:
a dishonest clock issuer could defeat its cutoff; original signatures and
canonical node verification still apply.

Node-signed `TimeRequest` needs no prior trusted clock. ExeMem-signed `TimeSample`
repeats the exact outstanding challenge/requester. The caller consumes that
challenge and measures round trip and elapsed time with a suspend-inclusive clock:

```
upper_now = S + server_error + ceil((round_trip + elapsed) / (1 - drift))
```

The shared integer helper bounds sample age, error and delay and refuses overflow.
A historical publication time cannot seed this clock. Reboot, lost anchor or
unsupported suspension measurement requires refresh before member disclosures.
ExeMem must meet its stated clock-error bound before signing time/admission.
Cleanup that relies on expiry needs a conservative **lower** bound after the end.

### Proposal verification and privacy

Active database readers may fetch original signed, encrypted proposal envelopes
to verify the dependencies of publisher incorporations. This preserves existing
canonical acceptance and does not expose proposal plaintext. Only the publisher
decrypts and settles proposals. Private moderation-state roots remain owner-only.
Both stored inventories and their positions remain independent. Grant expiry
stops new envelope locations and bytes, exactly as it does for published files.

Tom delegated this choice after the compatibility conflict was identified. This
contract adds no `AcceptEntry` bypass, unverified proposal stub or new ExeMem
authority over record validity.

## Storage authorities and recovery

Typed records/predicates live in `storage`, `recovery` and their modules. Each
pure transition must additionally win an expected-ETag compare-and-swap (CAS)
on its single named
authority. Reading one key then writing another is never a transaction.

| Decision | Authority | Required result |
| --- | --- | --- |
| Reserve/settle paid capacity | Account record | Unique allocation generations; maintenance reserve is inside the finite paid budget. |
| Bind an immutable file | File binding | One active slot; rebind only after exact abandonment/cleanup; published/retired files gain no second statement. |
| Prepare/publish/store/abandon | Slot record | Persist exact plan/result before exposing success; terminal decisions never return to preparing or claimed. |
| Protect/delete B2 bytes | Exact-version blob record | One-way holds and rejection boundaries; protect replacements before releasing old holds. |
| Refund physical storage | Account charge commitment | Consume the exact live charge once, even under a different credit sequence. |
| Install/cancel/retire snapshot | Database selector | Fresh namespaces; selected/candidate packs stay protected; cancelled candidates cannot return. |
| Activate/cancel transport | Migration record | Prepared wins one transition; active never silently becomes the old writer mode. |

Nodes receive exact multipart **part** URLs for R2 logs/packs and B2 file blobs.
The client supplies the complete ordered part numbers, lengths and SHA-256
commitments in `UploadIntent` before ExeMem authorizes any URL. ExeMem chooses
the provider upload id; the persisted multipart claim must match the client's
part plan exactly. The shared v1 limit is 256 parts. Canonical upload-intent,
slot-claim and publication bodies each have a 256 KiB cap, within the enclosing
1 MiB control-document limit.

Before log-upload initiation, part credentials or B2 holds, the LastDB producer
must budget the complete future `Publication` and final signed terminal reply.
Use exact known dependency identities and include every B2 receipt/hold and
original/current grant commitment. For evidence not yet known, use conservative
maximum encoded counts and lengths, fixed-width digest placeholders and maximum
`U64` widths. Close, split or replan a file whose projected publication exceeds
256 KiB or whose final reply exceeds 1 MiB. Future ExeMem adapters must enforce
this preflight evidence before provider side effects or hold acquisition. This
is a required integration precondition; generic shape validation alone proves
neither admission nor possession of uploaded bytes.

Each canonical exact-part URL credential is capped at 128 KiB, and the complete
canonical URL array at 512 KiB, including JSON escaping and array framing.
Together with the 256 KiB claim cap, one legal credential fits within a control
reply. `PartsAuthorized` returns a nonempty ordered prefix of the requested part
numbers and `next_part` names the next requested part, or is `null` when that
request is complete. The client requests the remaining original parts in a new
bounded control envelope. A prepare reply may return no credentials; it never
implies that every part URL was returned. Oversized provider credentials are
refused before authorization is exposed, rather than returning an oversized reply.

ExeMem initiates, selects and completes the upload. Persist a preparing intent
before initiation, then choose one upload id by slot CAS before issuing URLs.
Bound ambiguous initiation attempts and reconcile/abort unselected empty uploads
in the owned namespace. After URL issuance, upload id and part layout are immutable.
Clients receive no initiate, completion or unrestricted whole-object credential.

Physical object keys are unique per attempt/slot; file and committed-manifest
identities remain stable. R2 completion itself uses `If-None-Match: *`. Verify
the full file digest; ETags or client metadata alone are insufficient.
A missing object or expired URL does not settle an in-flight write. Reconcile
the same upload id to a terminal result, then check the object's write-id/bytes.
Cloudflare documents that an upload id completes once and, after `NoSuchUpload`,
no pending completion for it can commit. B2's exact-version adapter needs the
corresponding qualified completion/abort evidence. Uncertainty stays reserved.
[R2 reconciliation guarantees](https://developers.cloudflare.com/r2/api/s3/conditional-operations/#reconcile-an-ambiguous-completion).

After verified storage, durable quota and B2 holds exist, ExeMem wins the slot's
publication CAS with the exact signed `Publication`. Manifest delivery follows.
That manifest is the gossip visibility boundary. Lost replies reconcile the
identical statement. Abandonment cannot erase publication or refund uncertainty.
Quota downgrade blocks new allocation, not recovery reads or automatic deletion.
LastDB signs exact retirement instructions; ExeMem executes them.

Recovery pages every committed-manifest inventory and verifies files/dependencies.
One listing is not a global snapshot: report a verified vector and repeat repair
around concurrent publication. Before the first snapshot, start at verified birth.
Missing material means incomplete recovery, never an empty database or skipped gap.

The publisher snapshots an isolated, causally closed **published-state** view,
including required anchors and independently protected pending material. R2 native
packs exclude file-blob payloads; those bytes stay in B2. Exact B2 holds transfer
before old references retire. Delete cloud logs only with exact full-file coverage
and retirement evidence under an installed replacement; keep straddling ranges,
post-cut history and unresolved proposals. Unknown compacted status stays unknown.

Snapshot store/B2 inventories use `inventory::InventoryPage`, a current-snapshot
hash tree with at most 256 children/items per page and eight pages per proof
path. Canonical page bytes are bound by exact SHA-256 and length from the signed
manifest root through every selected child. Branch counts equal child totals;
leaf counts equal their objects. `InventoryProof` validates scope, generation,
namespace, provider role and exact leaf membership. Full restoration traverses
and counts the complete reachable tree; a single membership proof establishes
only its selected object. Old snapshot ancestry is not part of this tree.

Reserve cloud capacity and local workspace for a complete replacement before
ordinary work fills either. Snapshot creation never waits for blocked ordinary
uploads. `maintenance_device` derives a separate chain per scope, owner and
physical device. It has its own durable head/sequence and uses ordinary canonical
owner entries, with dependencies/preconditions from published state. LastDB
decides bounded retention actions; ExeMem checks owner authority and reserve use.

## Peer sessions

Both endpoints sign the same `PeerBinding`: service, role-ordered node/device
identities, observed authenticated transport-key hashes, selected protocol and
both fresh challenges. Match the actual encrypted connection and consume the
challenges before using its derived session id. `SessionAuthorization` binds one
scope, subject and exact attestation set to that session. Current permission
still gates every disclosure.

Messages are `HaveLog`, `HeadsPage`, `WantFile`, `FileChunk` and `Gap`, with logical
immutable ids rather than bearer URLs. Head pages are ordered, lane-homogeneous
and bounded, and expose committed contiguous coverage only. Chunks are bounded
canonical base64url. Verify the complete file and publication before replay or
forwarding. Runtime frames additionally bind session, scope and a monotonically
increasing per-direction counter, refusing replay.

Discovery uses ExeMem's bounded expiring contacts. Contacts grant no data access
or retention lease. R2 inventory repairs missed hints and disconnected groups.
Unavailable peers may use another peer, bounded encrypted forwarding or an
authorized R2 fetch. Every path retains the recipient gate.

## Migration and rollback

`ReplicationProfile` names original birth, exact publisher-verified baseline,
source fence, new epoch and reader/home-format floor. Import native bytes, both
histories, B2 references and original verification anchors into a fresh home.
There is no blanket exception for arbitrary legacy entries. Refuse activation
with any unhandled local queue, mixed-chain continuation or missing private
recovery material; preserve the original home while blocked.

The old-source fence stops publication, reconciles outstanding uploads and fixes
the frontier before activation. Target allocations/URLs are forbidden in prepared
state. Activation verifies exact profile/fence signatures and wins the migration
CAS. Future node code must select a home format that old relay-only binaries
refuse; a file that old binaries ignore cannot fence their local writer.

New epoch/lane-derived devices start new chains. Original streams stay at their
baseline positions. Never re-sign, renumber, discard or silently convert an
unpublished original to make activation succeed. Prepared may cancel before
target allocations exist. After activation, reverse migration requires a new
verified baseline/fresh compatible home including all subsequent accepted work.
Reopening an old home or toggling an endpoint is insufficient.

## Step boundary

This step supplies shared versions, encodings, typed documents/control records,
pure verification/transition rules and explicit adapter recovery obligations.
ExeMem's future submodule bump and runtime adapters belong to step 2. No private
deployment, home-format activation or primary change occurs here.

Use CI compilation, source/purity checks and independent review for these source
contracts. Qualify provider and node behavior with real isolated product operations
when implementing adapters. Builds/measurements stay in CI; scale workloads use
the local reference backend and live provider checks stay small and bounded.

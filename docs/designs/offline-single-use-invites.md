# Offline single use invitations through ExeMem

Date: 2026-12-04. Status: **review draft; not implemented**.
Tom requested this design for offline, single-use invitations through ExeMem,
with one-click sharing in People and VectorPlace. The direction is an explicit
publisher authorization prepared before the publisher goes offline. Detailed
wire formats and defaults below are proposals. Publishing this document does
not authorize implementation, deployment, primary changes or a release.

## 1. Outcome

A publisher names a database, chooses access and presses **Create and copy
invite**. Someone with the link opens it and presses **Join**. Their LastDB
obtains named membership and opens a local replica while every publisher
device remains offline. No contact-file exchange, public-key copying, separate
grant command or consent-code pasting is required on the ordinary path.

People owns the common invitation operation. VectorPlace invokes it and opens
the invited canvas. Installation may require an additional consent step; it
preserves the invitation and continues afterward. One-click sharing describes
the publisher action and the installed recipient's Join action, not silent
installation or permission consent.

The default role is `submit`: a member can propose additions and changes to
their own items. Joining and reading work without the publisher. Their proposed
changes still await publisher validation. A deliberately selected `write`
member uses the existing direct-write path; `read` is view only.

## 2. Current behavior and required protocol change

Today People requires a saved verified contact and an existing named grant
before making a named invitation. Its consent code wraps an open read token.
VectorPlace exposes the token and grantee key separately, and waits for canvas
indexing inside its Join request. These are separate causes of friction.

An ordinary LastDB grant is signed by the publisher and names a recipient key.
It cannot be signed in advance for an unknown key. Offline open-link admission
therefore introduces **a new authorization proof**, recognized by LastDB nodes
and relays. ExeMem does not fabricate an ordinary publisher-signed grant.

The proof combines a publisher-signed invitation, a claimant statement signed
by both the recipient and the invitation key, and an ExeMem-signed binding
receipt. All three originals remain verifiable. The existing publisher and
member signatures, database identity, record rules, published and pending
histories, schema authority, snapshots and retention ownership remain intact.

## 3. Authority and trust

| Component | Responsibility |
| --- | --- |
| Publisher LastDB | Sign the exact invitation authority, prepare published database bootstrap material, encrypt the join bundle and set fixed deadlines. |
| ExeMem | Authenticate requests, enforce account/quota limits, bind the first valid claimant atomically, attest its decision time, and deliver ciphertext. |
| Recipient LastDB | Prove identity and invitation possession, verify every statement, decrypt locally and verify/materialize the database. |
| Every other node or relay | Verify the complete admission proof before deriving this member's effective role. Apply the normal operation and record rules. |
| People | Coordinate create, inspect, redeem, recovery, contacts and app launch through one reusable interface. |
| VectorPlace | Supply canvas context and display joining, download and readiness progress. |

The publisher delegates **first-claim selection and its trusted time** to the
specific ExeMem receipt issuer named in the invitation. ExeMem cannot change
the database, role or access end, create an invitation, or impersonate a valid
claimant without both required signatures. It receives no publisher private
key or plaintext database read key.

Single use trusts ExeMem not to issue conflicting receipts to two legitimate
holders of the same link or backdate decisions. Nodes can check signatures
and scope independently; they cannot prove that no conflicting receipt exists.
Gossip may expose equivocation after access was given. Preventing that under a
malicious ExeMem would require a different ordering or witness design. This
bounded delegation is a change from a relay that only applies named grants.

An unused open link authorizes whoever possesses it. A self-declared contact
name does not establish that person's human identity. For a recipient whose
verified key is already known, use the simpler named-recipient path in section
12 rather than adding this delegation unnecessarily.

## 4. Signed statements and secret handling

The following are proposed logical objects, not an existing API contract.
Use canonical encoding, explicit protocol/domain separation and bounded sizes.

| Statement | Required signed contents |
| --- | --- |
| `InviteAuthorizationV1` | Environment and protocol version; random never-reused invite ID; publisher and self-certifying database identity; exact role; creation time; `accept_before_ms`; fixed `access_until_ms`; optional explicit absolute renewal end; single-recipient policy; invite redemption public key; encrypted bundle digest and length; authenticated ExeMem issuer/key identity; constrained app hint. |
| `InviteClaimV1` | Authorization hash; invite ID; stable claim ID; recipient node key and signed contact digest; exact issuer/environment; short-lived server challenge; request domain. Both the recipient node key and invitation redemption key sign the same canonical bytes. |
| `InviteReceiptV1` | Authorization hash; complete claim hash; recipient node key; immutable claim/state identity; trusted admission time; resulting role and fixed access end; receipt issuer/key ID. The receipt includes or references the exact original signed claim and authorization. |

Carry the exact signed contact with the claim and retained proof, or retain its
durable content-addressed original. Verify its signature, digest and node-key
match to the claimant/authenticated requester. People may use contact or
receiving-key fields only from that validated object; a digest alone is not
contact verification.

Use a fresh 256-bit invitation seed generated by the publisher's trusted client.
Derive separate invitation signing material and bundle encryption key with
distinct HKDF labels. Use the existing reviewed AEAD primitive and a fresh
nonce; never reuse signing-key bytes as encryption-key bytes. No extra X25519
key is needed for the anonymous bearer path.

Avoid a hash cycle: derive from an immutable preheader containing version,
invite ID, database, publisher and issuer/environment. Authenticate that
preheader as the bundle's associated data, then sign the preheader, limits,
derived redemption public key and ciphertext digest. Do not derive a key from
the final authorization hash that already contains that key's public value.

The bundle contains the read material and bootstrap anchors needed to accept
this database, bound to the publisher/database/environment. It does not contain
the publisher seed, executable commands or authority over another database.
Its ciphertext stays private in ExeMem storage until successful redemption.
Possession of the URL seed plus prematurely exposed ciphertext would reveal
the database key even without a valid receipt.

The shareable HTTPS link contains an opaque invitation ID and the seed in its
fragment, never an existing open read token in a path or query. GET, preview,
prefetch and challenge creation cannot consume it. Claims require an explicit
Join and a signed POST. Strip secrets from diagnostics, referrers, telemetry
and copied error text. The landing response uses no third-party resources and
does not cache invitation metadata or ciphertext publicly.

Fragment secrecy is not protection against page JavaScript: a page can read
its fragment. Key derivation, claim signing and decryption belong to the
trusted installed LastDB client. Prefer an OS-verified HTTPS association to
the installed launcher. If browser code handles the fragment during fallback,
that origin and code are part of the trusted client; do not claim protection
from a malicious script served there. Keep a local paste/open fallback when
verified handoff is unavailable.

## 5. Prepare an invitation before going offline

1. People asks LastDB to create or select the database using one durable
   operation/idempotency identity. On retry, reuse the same database and invite.
2. LastDB declares the app's schemas and prepares the signed invitation. Record
   its authorization in publisher-authenticated control history, with sufficient
   anchors to verify it and to retain it through snapshot/recovery.
3. Publish the database birth, schemas and a usable snapshot/history path to the
   configured relay. Prepare the encrypted bundle and verify its stored digest.
   An unpublished local canvas is not ready for an offline invitation.
4. ExeMem registers the exact authorization and private bundle, verifies the
   publisher and readiness dependencies, and creates the authoritative `OPEN`
   record. Registration retries must match identical authorization and bundle
   hashes; reuse of an invite ID with different contents is a conflict.
5. Return **Invite ready** and copy the same link. Clipboard failure offers
   **Copy again** without creating another invitation. **Preparing invitation**
   remains visible until the cloud prerequisites and registration are confirmed.

Readiness promises a recoverable published starting point, not a permanently
pinned snapshot. Later LastDB-authorized snapshots/trim may replace it while
preserving a current bootstrap path and the invitation/admission proofs.
Account suspension, an unavailable relay or a deleted database can still block
joining; report the actual condition rather than claiming readiness.

## 6. Single use state and the decision boundary

All regions and workers use one authoritative conditional-write ordering per
invite. Never reconcile independent successful claims by last-writer-wins.
The proposed storage is a private R2 control object per invite, using conditional
creation and ETag compare-and-swap, consistent with the R2 direction in
[gossip replication](gossip-replication.md). No new DynamoDB invitation table
is proposed. R2 documents atomic conditional writes and per-object strong
consistency; this does not supply a multi-object transaction or a transactional
wall-clock predicate. [R2 consistency](https://developers.cloudflare.com/r2/reference/consistency/)

| State | Allowed next action |
| --- | --- |
| Preparing | Verify prerequisites, then register `OPEN`; cancellation durably fences this ID/generation even before registration. No shareable ready link yet. |
| `OPEN` | Conditional transition to `BOUND` for one fully verified signed claim, or `CANCELLED`/`EXPIRED`. |
| `BOUND` | Irrevocably reserve the one recipient; persist its exact receipt as `CLAIMED`, or fail closed as `EXPIRED` if an in-time decision cannot be established. Never return to `OPEN`. |
| `CLAIMED` | Recover the same persisted receipt and bundle for the same authenticated recipient. Never assign another recipient. |
| `CANCELLED` or `EXPIRED` | Refuse new claims. Never reopen or reuse this ID. |

`BOUND` makes the R2 implementation's time and crash semantics explicit:

1. Verify both claim signatures and a fresh challenge, then win the
   `OPEN → BOUND` CAS containing the complete immutable claim. A challenge
   reserves nothing. A claim/cancellation race is decided by this CAS.
2. After binding is durably confirmed, obtain a trusted current-time upper
   bound `T`, including clock uncertainty, and require `T < accept_before_ms`
   and `T < access_until_ms`. Equality is expired. This
   conservative check ensures a successful binding preceded the deadline;
   a request that began before expiry but bound too late gains no access.
   Refuse if a bounded sample is unavailable; reuse the gossip design's clock
   discipline. The receipt retains this conservative time and its clock-bound
   metadata, not an unqualified local wall-clock reading.
3. Sign a receipt for that in-time decision and CAS the exact bytes into
   `BOUND → CLAIMED`. Return no signature, ciphertext or success before this
   commit. The decision was taken at `T`; persistence/recovery is not a new
   admission time and cannot extend access.
4. A crash in `BOUND` has produced no successful admission. Recovery may decide
   while still in time. Without persisted evidence of an in-time decision after
   the deadline, expire that bound operation and deliver no bundle. A lost reply
   after `CLAIMED` always recovers its original receipt, even after link expiry.

No correctness depends on an HTTP timeout releasing a reservation. State CAS
and exact receipt bytes resolve competing workers; a losing worker must not
serve its uncommitted signature. A repeated claim from the bound identity
resumes; another identity receives **Already used** without bundle disclosure.
A stable claim ID reused for different contents is a conflict. Challenge
refresh does not create another membership or move either deadline.

Cancellation is a publisher-authenticated transition from `OPEN`. Once binding
wins, cancellation is too late to promise prevention; report the actual bound
or claimed state. Cancelling a link does not revoke an existing member's access.
During preparation, cancellation writes a publisher-signed terminal marker for
the same ID/generation, including when no `OPEN` object exists. Delayed
registration must conflict with that marker. Without confirmation, show
**Cancellation pending** rather than claiming the invitation was cancelled.

## 7. Redeem and open the local database

1. The local client inspects the signed invitation and shows publisher,
   database, role and fixed access end. Match a known verified publisher key;
   stop on a mismatch. A new key is introduced through the link's trusted
   delivery channel, not independently verified by its display name.
2. Explicit Join saves a durable local operation and claim identity, obtains a
   short-lived challenge and signs it with both keys. A proposed challenge
   lifetime is 60 seconds; issue a fresh one after expiry without losing state.
   Authenticate ExeMem from the invitation's pinned issuer/environment.
3. ExeMem verifies both signatures and the signed contact's identity binding,
   then commits the state transition above. It returns the
   original authorization, claim and persisted receipt, then serves the private
   encrypted bundle only to that bound recipient's authenticated requests.
   Recovery authenticates the same recipient key; it must not depend on the
   publisher coming back or on a short-lived challenge remaining valid.
4. LastDB verifies all three statements and both claim signatures, checks
   identity, role, fixed deadlines and bundle integrity, then decrypts locally.
   Receipt retrieval after link expiry does not revive expired database access.
5. Register/attach the database idempotently. Verify birth, schema/control
   history and snapshot/tail through the normal bootstrap and replay path.
   Display **Access granted** and **Downloading canvas** separately. The
   database is **Ready** only when verified initial materialization is usable.

The bundle can be encrypted to the invite secret before the recipient is known;
it cannot be pre-encrypted to that unknown person's key. Single-use delivery
therefore also trusts ExeMem to withhold ciphertext from losing claimants.
Already disclosed ciphertext/keys cannot be recalled, and a recipient can copy
them. Membership expiry gates new authorized delivery, not erasure of old data.

## 8. Role derivation, expiry and durable verification

For this admission, the effective named role is the exact authorized role,
valid from receipt admission time `T` until the publisher-signed absolute
`access_until_ms`. Retain both bounds in the derived membership. A current
eligibility check requires its trusted clock interval wholly within these
bounds; unknown clock bounds fail closed. Neither ExeMem
nor the recipient may calculate a fresh `now + period`, extend the deadline,
increase the role, authorize a second recipient or subdelegate the invite.
Existing valid ordinary grants still combine under the existing grant-union
rule. Expiring this admission does not remove another valid permission.

Proposed default: `submit`, one recipient, a 24-hour claim window and an
initial access end 24 hours after creation. Display the exact end; claiming
late gives less initial access. Bound the claim deadline by the access end.
Custom deadlines must stay within the publisher's configured maximum. These
defaults need product review; they do not silently extend current grant policy.

Keep three settings separate: invitation claim deadline, this initial fixed
access end, and optional publisher membership renewal. Default to no automatic
extension. An opt-in must show and publisher-authenticate the exact role and
absolute renewal end in the authorization; it must not inherit a hidden People
default. When an owner device returns, it verifies the proof and may issue
ordinary named grants only within that explicit intent. Returning does not
move the authorized renewal end forward. ExeMem cannot renew. If initial access
ends first, delivery pauses until a genuine publisher renewal.

Every role consumer must recognize the new proof: local admission/`may`, relay
read and deposit gates, member stream discovery, direct writes, proposals,
blob access, publication, peer/gossip recipient gates, and app role display.
Do not implement this as an ExeMem-only allowlist or a People-only override.
It gives no schema, grant, snapshot or cleanup authority to a member.

Proposed canonical integration: a recipient-signed `invite_accept` control
entry carries the complete admission proof on the recipient's own stream.
It changes membership evidence only, with no record mutations. Verify it
under this explicit new admission rule; subsequent member entries cite it in
`seen_heads`. It must cite the publisher authorization and required verified
birth/control dependencies. Its order value must be at least receipt time `T`
and above every cited dependency and stream predecessor. Derive canonical permission
only from accepted proof metadata, so a backdated entry cannot acquire an
earlier role. Do not synthesize a publisher signature or exempt later entries
from `AcceptEntry`. Exact entry encoding and dependency rules require contract
review across LastDB and ExeMem before implementation.

A bounded authorization-only handshake can carry birth, invitation, claim and
receipt as positive transport evidence before fetching gated history. It
reveals no mutation locations to an ineligible peer and does not import
canonical grant state before history verification. Sending nodes enforce the
same current recipient gate as the gossip design, including enqueue, send,
retries and forwarding. Authenticate the peer and authorize each database.

Replicate and snapshot the original proof and effective membership; recovery
must not require an expired invitation URL, a live publisher or ExeMem's
short-lived invite cache. Keep historical signature-verification keys and the
publisher-authenticated receipt issuer identity. An arbitrary key fetched
from a relay URL is insufficient. Preserve evidence needed to validate old
published writes after the member's access ends.

## 9. People and VectorPlace product interface

People exposes one durable operation family, through the supported restricted
app interface, with `create`, `inspect`, `redeem`, `status`, `cancel` and
`copy_again`. These are proposed operations, not commands to run today.
Creation takes the database, role, fixed deadlines, renewal intent, registry
app hint and idempotency identity. Persist local progress and batch independent
metadata reads instead of serial grants/heads/relays polling.

VectorPlace's primary action is **Create and copy invite** after entering the
canvas name. Existing canvases offer **Invite another person**, which creates
a fresh invite ID. **Copy again** reuses the current unused invite; show claimed,
expired and cancelled status instead of encouraging reuse of a spent link.
Show the selected role:
**Can view**, **Can propose additions and edits to their own items**, or
**Can edit any item**. Role and expiry controls can be advanced, but their
current values and resulting access end remain visible. Never silently create
an `any` grant or upgrade submit to write.

The incoming link opens the trusted launcher even when VectorPlace is closed.
Use registry app identities and verified launch association, never a fixed
localhost port or link-supplied shell command. If an app is absent, offer its
signed registry installation, retain the invite in local private state, then
continue. An app hint cannot grant app permissions or authorize arbitrary code.

Remember a new contact as **Joined via invite; identity not independently
verified**. Preserve existing verified contact names/keys. Exporting or
independently verifying contacts remains available without blocking invitation
admission. Signature possession alone must not upgrade a contact's trust label.

Join returns a durable operation handle promptly. Opening the canvas shell
does not wait for full key enumeration and indexing. Show **Joining**,
**Access granted**, **Downloading canvas**, then **Ready**, with actionable
expired/already-used/unavailable errors. Repeat Join, restart, installation and
network loss resume the same operation. Offline redemption must not say
**Waiting for publisher**; later submit proposals may say that accurately.

## 10. Recovery, cleanup and operational boundaries

| Condition | Required behavior |
| --- | --- |
| Two recipients claim together | One binding wins. The loser gets no receipt or ciphertext. |
| Publisher cancels as a claim arrives | The authoritative `OPEN` CAS decides; report too late after binding. |
| Response lost after claim commit | Same recipient recovers the same receipt/bundle and database attachment. |
| Worker fails between binding and receipt | Keep the recipient binding; finalize in time or expire closed. Never free it for someone else. |
| ExeMem cannot confirm authoritative state | Return unavailable/unknown; do not redeem from a stale replica. |
| Publisher remains offline past access end | Pause new authorized delivery. Require an ordinary publisher renewal. |
| Snapshot or log checkpoint changes | Use the current verified bootstrap path; preserve needed admission evidence. |
| Issuer key changes | Verify the issuer chain authorized by the publisher. Unrecognized issuers fail closed. |

State recovery must never restore an older `OPEN` over a terminal claim or
cancellation. Retain compact terminal records through all supported request,
backup-restore and replay windows; never reuse an invite ID. Before any eventual
deletion, retire its registration generation so stale registration/claim
requests cannot recreate it. A failover unable to prove the latest generation
fails closed. This retirement/fencing contract is an implementation prerequisite.

LastDB determines retention for published invitation/admission evidence and
database recovery. ExeMem may expire invitation delivery ciphertext after its
fixed usefulness window, with authenticated recovery guaranteed through the
access end; it cannot independently retire database history or snapshot data.
Its terminal transport bookkeeping is separate from database retention.
Recovering saved recipient state after that window uses the ordinary database
restore path and retained admission proof, not a reopened invitation.

Bound registration sizes, challenge rates, pending invitations and bandwidth
under the publisher's paid account. A signed expired/replayed request must not
allocate new state. Use stateless short-lived challenges where possible; status
reads do not write a nonce per poll. Emit redacted stages and durations so
preparation, claim, download and indexing delay can be distinguished.

## 11. Implementation boundaries and qualification

The implementation spans LastDB's versioned authorization/entry contracts and
node persistence, ExeMem claim/delivery service, People's common interface and
the VectorPlace UI. Capability negotiation must reject unsupported nodes and
relays explicitly. Old nodes must fail closed on the new entry/proof, rather
than silently skipping its authority and diverging. Release the verifier and
recovery support before enabling creation. No hidden database kind or parallel
record/sync engine is introduced.

Required product qualification runs in existing isolated CI operation paths
with synthetic data: prepare, stop all publisher devices, join through People
and VectorPlace, read verified canvas data, and demonstrate read/submit/write
behavior. Exercise competing claims, preview GETs, restart/lost replies,
claim/cancel and deadline races, unknown issuers, spent-link replay, snapshot
catch-up and restore. Confirm single-use state survives the supported failover
path, and secrets never enter retained output. Include the closed/absent-app
handoff and preserved invitation after installation.

Concurrency and throughput work uses the in-process/reference relay on an
isolated CI runner, never AWS or DynamoDB. Keep live ExeMem checks small,
functional and bounded. Do not add tests, a fixture harness or local LastDB
builds/benchmarks. A later task that changes CI, deployment, monitors or
scheduled operational resources must update the unified failure inventory.
This documentation task changes none of those resources.

Before enabling creation, settle the canonical encodings/cryptographic review,
receipt issuer/key rotation, trusted-clock bounds, R2 decision/recovery and
generation-retirement rules, app launch association, compatibility rollout and
consumer defaults. Those are concrete implementation gates, not a claim that
offline invitations already work.

## 12. Known recipients and source references

When the recipient's independently verified key is known, prepublish its
ordinary publisher-signed grant with a fixed end and seal the join bundle to
that key. Apply the same explicit finite opt-in rule for any renewal; default
to no automatic extension. ExeMem can hold it for authenticated pickup while
the publisher is offline. This
needs delivery support, but no unknown-recipient delegation. It shares the
same People/VectorPlace operation and progress UI.

Current source anchors:

- [People invitation prerequisites](https://github.com/EdgeVector/people/blob/ffa2db051284645aa45665a8fc6be8a40ef142b7/src/app.py#L176)
  and [consent acceptance](https://github.com/EdgeVector/people/blob/ffa2db051284645aa45665a8fc6be8a40ef142b7/src/sharing.py#L301).
- [VectorPlace Join and canvas selection](https://github.com/EdgeVector/vectorplace/blob/562aff3e060ce6661efddf6cffb6b3f15676eee3/src/store.ts#L1302).
- [Current app contract](../app-api.md), [shared databases](shared-databases.md),
  [relay protocol](relay-protocol.md) and [gossip replication](gossip-replication.md).
- [Current publisher grant verification](../../contracts/mutation_log/src/grant_verify.rs).

These references describe existing grants and transport. The offline invitation
proof, ExeMem first-claim delegation and application flows above are new design.

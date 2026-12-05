# Publisher online invitations for People and VectorPlace

Date: 2026-12-04. Status: **review draft; not implemented**.
Tom chose to require the publisher device online so it can sign ordinary
grants and preserve the protections against a cloud relay. This replaces the
[withdrawn offline proposal](offline-single-use-invites.md). One-click sharing
remains the product goal. Publishing this draft enables no feature and does
not approve implementation, deployment or a primary change.

## 1. The experience

The publisher names a canvas, chooses access and presses **Create and copy
invite**. The recipient opens the link and presses **Join**. Their contact and
key exchange happen automatically. The publisher device accepts the request
under the saved invitation intent, signs a normal named grant, and returns
join material sealed to the recipient. No second publisher click is needed.

The exact device that created the invite is its coordinator and must run
LastDB to complete acceptance. The People or VectorPlace window can be closed.
When that device is offline, show **Waiting for publisher** and resume
automatically when it returns. Another publisher device being online does
not automatically authorize it to take over this invitation.

People owns the reusable invitation operation and policy. VectorPlace invokes
it with canvas context and opens the resulting database. An absent app needs
installation consent, with the invitation preserved afterward. Link opening
and installation never spend an invitation; explicit Join submits a request.

## 2. Security contract

Only the publisher signs grants. Membership is the existing signed grant
chain, with existing read, submit and write semantics and grant-union rules.
A link, claim, queue acknowledgement or completion message is not a grant.
There is no new canonical admission proof, `invite_accept` entry, delegated
signer or ExeMem first-claim/time authority.

ExeMem relays encrypted messages and applies transport/account limits. It may
delay, reorder, replay, drop or fork its queue; none of those actions may cause
two recipients to be granted this single-use invitation. The authoritative
winner, expiry, cancellation and grant operation state live durably on the
designated publisher device. Cloud delivery status is never a local decision.

The link authorizes requesting access under one saved publisher intent. It
does not authorize arbitrary new membership or changing the chosen role.
Anyone holding an unused open link can compete to claim it; a contact name
does not prove the human's identity. The winner is the first valid request
accepted by the publisher, not necessarily the first person who clicked.
ExeMem's ability to reorder or withhold requests remains an availability limit.

The publisher private key and database read key stay outside ExeMem plaintext.
The invitation secret proves link possession but cannot decrypt the final
join material. That response is encrypted only to the validated recipient key.

## 3. One device owns the single-use decision

One designated publisher device serializes each invite's local operations.
Persist its device/incarnation identity, exact descriptor, private invitation
material, access settings and grant-operation identity before making a ready
link. Concurrent workers on that same device use one durable local
compare-and-bind operation; an in-memory lock alone is insufficient.

Other owner devices refuse to process the intent, even if they possess the
same publisher node key. There is no automatic failover, cloned coordinator
or eventual multi-device merge that chooses between already signed grants.
A new invite can be created elsewhere, but that does not cancel an old invite
whose coordinator is unavailable.

Normal process restart resumes the same durable journal. Do not reconstruct
an unused invite from a signed link, an ExeMem backlog, a database grant list
or an older restored home. If journal completeness or device-incarnation
ownership is uncertain, refuse that invitation and require explicit retirement
or recovery; never recreate `OPEN`. A restored/new device cannot activate the
old incarnation. Define these recovery fences before enabling the feature.

## 4. Authenticated encrypted exchange

These are proposed logical message contents, not existing API wire formats.
Use bounded canonical encodings, explicit domain/version separation and the
existing reviewed contact/signature and sealed-message primitives.

| Message | Required bindings |
| --- | --- |
| Publisher-signed descriptor | Environment/version, random never-reused invite ID, publisher/database identity, coordinator device/incarnation, authenticated publisher contact/encryption endpoint, request route, exact role, claim deadline, finite access/renewal limits, possession public key and constrained registry app hint. |
| Recipient claim | Descriptor hash, stable claim ID, publisher/database/coordinator, recipient node key and exact signed contact including its encryption key. The recipient identity and invite possession key sign the same canonical statement. |
| Publisher-signed completion | Descriptor and claim hashes, invite/operation ID, bound recipient key, database, exact ordinary grant entry hash/stream reference, role and grant end, and sealed join-bundle digest. |

The publisher retains the exact descriptor in its local intent. Incoming
messages must match it; the relay cannot supply revised intent or expiry.
Verify the actual signed recipient contact, its digest, its signing identity
and the encryption-key binding. A signed digest without its validated original
is insufficient. Never accept an endpoint or receiving key substituted by XM.

Generate a fresh high-entropy invitation secret in the trusted client and
derive its possession signing key with domain separation. The shareable HTTPS
link carries an opaque invite ID, secret and publisher-computed descriptor
hash in its fragment. Check that exact hash before displaying or trusting a
fetched descriptor, using its endpoint, or signing a claim. A signature whose
key came from a substituted descriptor is insufficient. The link carries no
database read token or read key. Fetching the descriptor or previewing the link
does not claim it. Persist the complete signed claim locally before sending;
retries retain the same claim identity and contents. Refresh only the outer
transport authentication nonce if necessary.

Encrypt the signed claim to the publisher contact authenticated by the pinned
descriptor. After binding and grant publication, first seal the join bundle
to the recipient contact, producing ciphertext `C`. Sign the separate
completion over the digest of `C`, then send that completion and `C` inside
a recipient-encrypted delivery envelope. The recipient decrypts the outer
envelope, verifies the publisher completion signature, all identity/grant
bindings and `C`'s digest, then decrypts the bundle and verifies the ordinary
grant before attaching the exact database. The completion does not sign its
own enclosing ciphertext. The invite possession secret must never be a
fulfillment decryption key.

Known publisher keys must match existing verified People contacts. A new
publisher is introduced through the link's trusted delivery channel; neither
a self-signed contact nor its display name independently verifies the human.
Remember new contacts with an invitation-introduced trust label and preserve
existing verified identities.

Trusted installed clients perform secret handling. Prefer an OS-verified
HTTPS association with the native launcher, without hard-coded localhost
ports. Browser scripts can read fragments: any fallback page handling the
secret becomes part of the trusted client, not protection from a malicious
page origin. Provide a local open/paste fallback; strip secrets from telemetry,
referrers, logs and copied diagnostics. Do not load third-party resources on
the handoff page or publicly cache private invitation messages.

## 5. Publisher state and ordinary grant recovery

| State | Meaning and allowed transition |
| --- | --- |
| Preparing | Persist local intent and publish database bootstrap dependencies; then `OPEN`. A local cancellation fences delayed preparation. |
| `OPEN` | Accept one verified claim into `BOUND`, or become `CANCELLED`/`EXPIRED`, using a local conditional commit. |
| `BOUND` | One immutable recipient and grant operation. Resume that operation; never return to `OPEN` or select a different recipient. |
| `GRANTED` | The exact ordinary signed grant is committed locally. Publish/reconcile that entry and prepare the recipient-sealed result. |
| `FULFILLED` | Retain the same completion and ciphertext for authenticated recovery by the bound recipient. |
| `CANCELLED` or `EXPIRED` | Refuse claims. Do not reuse the invite ID or let a stale queue message recreate it. |

Before `OPEN → BOUND`, validate both claim signatures and contact, check the
exact local role/settings and claim deadline, and durably save the winner.
Use the publisher device's bounded clock, not a relay timestamp. Require a
conservative current-time upper bound strictly below the deadline; unavailable
clock bounds fail closed. Clicking before expiry does not reserve acceptance
if the publisher processes the request afterward. Persist the decision time
and exact finite grant/renewal parameters at binding so retries cannot move
their ends. A delayed grant commit must still be within those persisted limits.
If those limits have already ended, fail that bound operation without granting;
retain the spent binding and do not calculate a fresh end.

Binding consumes the invite's one recipient slot. Same-claim or same-bound-key
recovery resumes; a different recipient receives **Already used**, with no
join material. Duplicate queue deliveries, worker restarts and lost responses
never release the binding. ExeMem need not reliably deduplicate to preserve
this guarantee.

Grant issuance needs a recoverable idempotent operation in the normal LastDB
grant-authoring path. Persist the stable operation digest and exact signed
grant result with that grant's durable commit. The marker contains no invite
secret or private contact material and supplies no membership authority.
After a lost reply, query/reconcile this operation and reuse its existing
entry. Do not issue another grant with a fresh `now + period` or infer success
from a role match that could belong to another grant. The current app contract
does not supply this complete invitation workflow; defining this local
idempotency/recovery support is an implementation requirement.

Do not claim a cross-database atomic transaction between an app journal and
grant storage. The local `BOUND` record precedes grant submission; the grant
operation's own durable marker closes the crash window. A crash before the
app records `GRANTED` recovers the same operation. A spent journal/operation
marker must survive every supported replay/recovery window.

Confirm the exact named grant reached the configured relay before delivering
the sealed join result. Publication failure keeps the same bound operation
pending; it never permits another claimant or a replacement grant. Only the
bound recipient can fetch its persisted result, authenticating with that key.
An invitation-queue acknowledgement alone cannot advance local grant or
signed-log publication state; use the normal grant publication confirmation.

## 6. Expiry, cancellation and membership settings

Invitation expiry limits when the publisher may bind a new recipient. It
does not revoke a grant already signed. The ordinary grant has its own finite
end and optional explicit finite renewal intent, using existing People/LastDB
semantics. Display these separately. Proposed default role is `submit` and
claim window 24 hours; review final consumer defaults before implementation.
There must be no hidden extension from an app default. A period-based access
end is computed once by the online publisher, bounded by any absolute limit
in the saved intent, and then retained unchanged for operation retries.

Removing a member stops renewal under the existing rules; it cannot recall
already delivered keys or immediately revoke a still-valid grant. A weaker
invitation does not narrow another stronger grant held by that recipient.
Submit changes still require publisher validation; write members retain the
ordinary direct-write path. Schema, grant, snapshot and cleanup authority stay
publisher-owned, and the published/pending histories remain separate.

Cancellation is confirmed only by the coordinator's durable local transition.
If it wins before binding, no grant may be issued. After binding, report too
late to cancel this link and reconcile the existing grant operation before
offering ordinary membership removal. During coordinator downtime, a request
from another device is **Cancellation pending**, not cancelled. A pending
cancellation is not guaranteed to beat a claim the relay delivers first.

After a grant exists, invite expiry or queue cleanup does not change it. Keep
the result available for bounded authenticated recovery while it is useful,
withhold delivery after the recipient has no applicable read access, and use
normal database restore/access renewal afterward. Never reopen the invitation
to recover a replica. LastDB owns database history and recovery retention;
ExeMem manages only its transport queue under bounded retention instructions.

## 7. Shared People and VectorPlace flow

People exposes durable `create`, `inspect`, `request_join`, `status`, `cancel`
and `copy_again` operations through the supported restricted app interface.
Creation takes the database, role, visible lifetime/renewal settings, app hint
and idempotency identity. These names are design proposals, not commands to
run today. Private local intent is never stored in a database shared with
recipients. Independent metadata reads remain batched.

The existing LastDB daemon needs a resumable publisher invitation worker
registered under the user's local People intent. It checks coordinator
ownership and saved policy before calling the normal signer. This keeps the
UI closed without adding an independent granting agent or accepting policy
from a cloud inbox. Define its restricted app/daemon contract and lifecycle
in the implementation; this design adds no launchd job or automation.

**Create and copy invite** prepares the canvas schemas and a published
bootstrap path before returning **Invite ready**. Show preparation progress;
clipboard failure uses **Copy again** on the same unused invite. Existing
canvases offer **Invite another person** with a fresh ID. Show spent, expired
and cancelled states instead of copying an already-spent link unnoticed.

Recipient progress is **Request sent → Waiting for publisher → Access granted
→ Downloading canvas → Ready**. Queue delivery alone is not access. Verify the
ordinary grant before **Access granted**, and finish verified initial
materialization before **Ready**. Return a durable operation handle promptly;
canvas key enumeration/indexing runs after the shell opens, with progress.

The launcher opens the exact invited database when the app is closed. If
absent, offer the constrained registry app's signed installation, preserve the
request locally and continue afterward. A link cannot provide shell commands,
arbitrary launch endpoints or app permissions. GET, previews, app installation
and repeated clicks must not create new recipient claims or new invitations.

## 8. Scope, qualification and remaining details

This requires new invitation transport, a publisher-local coordinator and
grant-operation recovery support, plus People/VectorPlace UX. It does not
require a new membership entry, ExeMem admission receipt, delegated grant,
cloud-controlled trusted time or a new database kind. Existing nodes and
relays continue to validate ordinary named grants. Unsupported invitation
or workflow versions fail explicitly without a public-read fallback.

Future isolated CI product qualification must create the invite, close the
publisher UI, join with its LastDB daemon running, verify the ordinary grant
and canvas data, and stop/restart the coordinator to prove queued waiting and
resumption. Exercise concurrent distinct recipients, replay/reordered/forked
XM messages, cancellation/expiry races, lost grant replies and lost result
delivery. Only one recipient can receive a grant/result for the same invite.
Verify state loss/restore refuses unsafe reactivation, mismatched contacts
and substituted keys fail, and secrets stay out of retained output.

Use synthetic data and the reference relay for concurrency/throughput on CI,
never AWS/DynamoDB load. Live cloud checks remain small and bounded. Tests,
fixture harnesses and local LastDB builds/benchmarks remain off. The future
implementation task must update the unified failure inventory if it changes
CI, deployment, monitoring or scheduled operational resources. This document
changes none of those resources and proves no new runtime behavior.

Before enabling creation, settle message encodings and cryptographic review,
the local journal/grant marker retention contract, coordinator incarnation
and recovery fences, bounded-clock behavior, private queue limits/cleanup,
app handoff and worker permission/version negotiation. All are implementation
gates for the simplified publisher-online direction.

Related current contracts: [app API](../app-api.md), [relay protocol](relay-protocol.md),
[shared databases](shared-databases.md), [grant verification](../../contracts/mutation_log/src/grant_verify.rs)
and [gossip recipient gates](gossip-replication.md). Ordinary grant authority
remains the basis of all of them.

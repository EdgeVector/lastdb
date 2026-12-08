# Simple publisher online invitations

Date: 2026-12-04. Status: **superseded by [encrypted mailbox](encrypted-mailbox.md#database-authority-stays-in-lastdb) (approved 2026-12-05, amended 2026-12-06, handed off to People 2026-12-07)**.
This was the earlier People/VectorPlace invitation draft. The
[offline proposal](offline-single-use-invites.md) remains withdrawn.

Replacement (approved 2026-12-05, amended 2026-12-06, handed off to People 2026-12-07):
[encrypted mailbox](encrypted-mailbox.md#database-authority-stays-in-lastdb)
keeps ordinary publisher-signed grants and the two-message request/join flow,
and replaces this page's LastDB Cloud queue with write-once mailbox objects
under `m/<hex>` and a single-use address-bound upload voucher while invitation
policy lives in People.

## The user flow

1. Publisher: **Create canvas and copy invite**. For an existing canvas,
   **Invite another person** creates a fresh link.
2. Recipient: paste the link into installed People or VectorPlace and press
   **Join**. No contact files, public keys or separate grant commands.
3. The publisher device grants access automatically. Show **Waiting for
   publisher → Downloading → Ready**; ready means verified local data is usable.

The creating device must run LastDB, but its People/VectorPlace window can be
closed. Requests wait while that device is offline. The first version assumes
the apps are installed. Automatic opening of a received link and installation
are later work; this version does not promise recipient click-to-open.

## One private invitation record

The publisher saves one local record: random invite ID, a verifier for a fresh
256-bit bearer token, database, creating device, role, expiry and the normal
People grant settings. Retain the exact link in protected local secret storage
for **Copy again** and restart recovery; a verifier alone cannot recover it.
Default to `submit` and a 24-hour claim window; show the role and membership
lifetime. Keep private intent outside the shared database.

The link fragment carries the token and the complete publisher-signed invite:
ID, token verifier, publisher contact/encryption key, database, role, limits,
creating device and version/environment. It contains no database read key.
Because this signed content comes in the link itself, no descriptor fetch or
separate descriptor-hash pin is needed. Verify its signature before using the
publisher contact. A known publisher key must match the
saved contact; a new key is introduced through the link's trusted delivery
channel, not independently verified by its display name.

## Two messages and an ordinary grant

| Message | Contents and protection |
| --- | --- |
| Join request | Invite hash, token, stable request ID and recipient's actual signed contact. The recipient signs this body and encrypts it to the publisher key from the link. |
| Acceptance | Invite/request IDs, recipient, database, exact ordinary grant reference and normal join material. The publisher signs this body and encrypts it once to the validated recipient key. |

Use canonical versioned encodings and the existing reviewed signature,
contact and encryption primitives. Verify the actual contact's identity and
encryption-key binding. The token travels only inside the encrypted request;
it replaces a separate invitation signing key and second request signature.
The invitation secret cannot decrypt the acceptance. After decrypting it,
the recipient verifies the publisher signature, request/recipient/database
bindings and ordinary grant before attaching the database.

LastDB Cloud only carries ciphertext and applies transport limits. Its queue can
delay, reorder, replay or fork requests without gaining authority to grant
access. It receives no publisher private key or plaintext database read key.
No new membership proof, entry kind, delegated signer or relay receipt exists.

## The safety rules that stay

- **One device decides.** Only the creating publisher device processes this
  invite. A worker in its running LastDB daemon follows the saved People
  intent; it never accepts policy supplied by LastDB Cloud. No automatic failover.
- **Bind once, durably.** Validate the exact saved invite, token, recipient
  signature/contact and expiry using the publisher's normal local time policy.
  Atomically bind the first valid request to one recipient before granting.
  Same-recipient retries resume; another recipient gets **Already used**.
- **Recover the same grant.** Fix the grant parameters and operation ID when
  binding. The normal grant signer must commit an idempotency marker with its
  exact grant result, so a crash/lost reply returns that entry without extending
  its end. The current grant call alone does not provide this workflow; this
  recoverable operation is required implementation work. Do not assume a
  cross-database transaction with the app's invitation record.
- **Deliver after publication.** Confirm that exact normal grant through the
  existing signed-log publication path, then save and deliver the acceptance.
  Retain it for bounded, recipient-authenticated recovery while access is
  valid. A queue acknowledgement is not a grant or publication confirmation.
- **Never reopen.** A timeout, expiry, cancelled link or lost result cannot
  free a bound invite. If local state was lost or restored inconsistently,
  refuse it; do not reconstruct an unused invite from the link or cloud queue.
- **Cancel before binding.** Confirm cancellation only after the creating
  device saves it. While that device is offline, cancellation is pending.
  After binding, recover the grant and use normal membership removal rules.
- **Keep normal permissions.** Invitation expiry limits new acceptance;
  ordinary grant expiry/renewal controls membership. Retries do not extend
  either. Existing stronger grants still count. Submit edits still await
  publisher validation, and ordinary grant removal stops renewal.
- **Keep secrets local.** Trusted installed clients handle fragments and
  plaintext messages. Do not log tokens, join material or message bodies.
  Previews and GETs cannot consume an invite; explicit Join submits a request.

## Small implementation surface

People owns `create_invite`, `join`, `status` and an owner-local `cancel` action.
These are proposed interfaces. VectorPlace only calls them and shows progress;
it does not implement another invitation protocol. Create/status retries keep
the same operation and link; **Copy again** never remints it. Publish the
database identity/schemas and bootstrap data before saying **Invite ready**.
Join returns an operation promptly, then loads/indexes the canvas in the
background. No new daemon job, scheduler, database kind or grant verifier.

Defer automatic installation/link opening, multi-device takeover, editable
invites, custom lifetime controls and a new renewal UI. The implementation
still needs a private durable journal, the resumable daemon worker and grant
operation marker, two sealed message formats and a LastDB Cloud mailbox with bounded
retention/rates. Loss of trustworthy journal ownership must refuse processing.

Before enabling it, use isolated CI product operations with synthetic data to
join, stop/restart the publisher, race two recipients, replay requests and
recover lost grant/result replies. Verify one recipient, one exact grant and
usable canvas data. Keep tests, local LastDB builds/benchmarks and AWS load off.
Update the failure inventory if implementation changes operational resources.
This documentation change enables no feature and approves no implementation.

Existing contracts: [app API](../app-api.md), [ordinary grant verification](../../contracts/mutation_log/src/grant_verify.rs)
and [relay protocol](relay-protocol.md).

# Encrypted bulletin-board cloud contract 1.1

Status: **dormant contract draft; no deployed endpoint or SDK implementation**.
The Rust types, constants, signing inputs and pure validation in
[`contracts/bulletin_protocol`](../../contracts/bulletin_protocol/src/lib.rs)
are the wire authority. This guide explains that contract and the storage/adapter
obligations needed before activation. It is independent of `/relay/v1` and the
LastDB `gossip_protocol`; it changes neither existing protocol.

This service stores small encrypted announcements for multiple apps. LastDB uses
it for peer discovery. Normal mutation locations travel over peer connections;
R2 retains mutation logs/catch-up/restore and B2 retains every file-blob payload.
It does not implement a persistent mutation mailbox or a NAT forwarding relay.

## 1. Namespace, trust and provisioning

`Scope` binds `service_id`, `account_id`, `account_epoch`, `board_id` and
`board_epoch`. Each is an opaque 32-byte identity. Account and board incarnations
are never reused. Service roots, expected service/environment and HTTPS endpoint
come from authenticated configuration, never a request or an untrusted `key_id`.

`Actor` binds a registered opaque `app_id` to its raw Ed25519 `signing_key`.
Different apps use separate boards by default. Owner policy may explicitly allow
several apps to share a board; sharing a database alone grants no app access.
Keys and capabilities must enforce the intended app isolation.

The v1 data API starts with a provisioned board and a service-signed `Lease`.
The issuer must first verify owner policy, app/subject identity, payment eligibility
and finite account-wide slot allocation. Reserve all board/slot control overhead
and maximum payload capacity against an authoritative account budget. Allocating
several boards must not multiply a signed allowance. Provisioning/lease issuance
integrates with ExeMem's account/access control plane; it is not an unimplemented
public endpoint implied by the four data routes below.

A `Slot` is an assigned `slot_id` plus fixed `generation`. Its durable authority
also fixes the writer actor. V1 has no slot reassignment, generation reuse or
fence reclamation. These are required provisioning invariants, not facts inferred
from a caller's strings or a signed byte-limit claim.

## 2. Representation and hard limits

| Value | Encoding or limit |
| --- | --- |
| Protocol | Independent major `1`, exact revision `1` |
| `Id` | Exactly 64 lowercase hex characters; no placeholder resource/key identities |
| `U64` | Canonical decimal JSON string, including times and revisions; no JSON numbers or leading zeros |
| Binary fields/signatures | Canonical base64url without padding |
| Signed card | At most 32 KiB, including signature and all recipient wrappers |
| Decoded encrypted payload | At most 16 KiB |
| Recipient wrappers | 1–16, sorted uniquely by recipient actor and encryption key |
| Complete HTTP request bundle | At most 64 KiB before parsing and after canonical encoding |
| Complete signed reply/page | At most 256 KiB |
| List count / assigned slots in a lease | At most 16 |
| Cursor | At most 2,048 bytes |
| Access lease / card lifetime | At most 120 seconds; further bounded by underlying authorization |
| Request validity | At most 30 seconds from the service's trusted current time |

Reject unknown fields, unsupported variants and invalid encodings. Use the shared
`decode_request`/`decode_reply` raw bounds before deserializing. Validate encoded
envelopes, not just decoded payload lengths. These are initial protocol limits,
not performance or monetary claims.

`Signed<T>` carries `protocol`, `revision`, `key_id`, `body`, `signature`. Its exact
Ed25519 signing input is `UTF8(T::DOMAIN) || 0x00 || JCS(unsigned envelope)`.
`key_id` is SHA-256 of the configured raw public key. `digest()` hashes that input
followed by the raw signature; `canonical_bytes()` returns the complete signed
envelope. Domains and full-envelope caps are defined by each Rust body type.

## 3. Authorization

The issuer-signed `Lease` binds scope, subject actor, the subject's raw X25519
recipient key, board-read permission, exact allocated writer slots, policy hash,
inclusive `not_before_ms` and exclusive `not_after_ms`. A write lease does not
imply whole-board read permission. Issuance must cap its end by every applicable
owner/app grant and payment authorization. A retained encryption key grants no
new service access after expiry.

Every request proves possession of its subject signing key and names the exact
lease digest. `api::verify_bundle` verifies issuer and subject signatures, scope,
rights, request lifetime and card bindings. No nonce database is needed for this
verification; mutation replay is constrained by signed conditional revisions and
the durable slot authority. Discovery-related authentication may still use
DynamoDB under the accepted architecture.

Runtime adapters must also verify active account/board generations and assigned
slot ownership. Recheck current lease/access immediately before disclosing a
reply after asynchronous work. Card payloads must still be unexpired then.
Admission-time validation does not promise cancellation of an already accepted
provider operation when its request or grant later expires.

## 4. HTTP data API

All operations use authenticated HTTPS, `Content-Type: application/json`, method
`POST`, and no query parameters. The adapter requires the actual path to equal
`request.body.operation.path()`; the signed discriminant binds the exact route.
There is no caller-selected bucket, provider prefix or arbitrary URL.

Every body is an `api::AuthorizationBundle`:

```text
{
  lease: Signed<auth::Lease>,
  request: Signed<api::Request> {
    body: {
      scope, subject, lease_digest, request_id, not_after_ms,
      operation: ...
    }
  }
}
```

This notation names Rust types; it is not a signed executable JSON example.
Compute `request_id` from the request body with that field zeroed using
`Request::bind_request_id`, then sign. Changing the deadline or any operation
field changes the request id. A mutation's slot revision/item identity remains
stable across equivalent fresh request envelopes.

| Route | Signed operation body | Required permission |
| --- | --- | --- |
| `/bulletin/v1/put` | `kind: put`, `expected_revision`, `item: Signed<Item>` | Exact assigned writer slot |
| `/bulletin/v1/get` | `kind: get`, `slot`, `include_item` | Board read for payload; board read or exact assigned writer slot for metadata only |
| `/bulletin/v1/list` | `kind: list`, `cursor`, `limit` | Board read |
| `/bulletin/v1/delete` | `kind: delete`, `slot`, `expected_revision` | Exact assigned writer slot |

### Put

The item header fixes scope, writer, slot, next revision and exclusive expiry.
Require `item.revision = expected_revision + 1`, an actual writer signature and
expiry later than current service time, no later than the lease end or maximum
card lifetime. The item's digest commits to the entire signed encrypted envelope.

`SlotRecord::plan_put` produces the exact next authority. A matching current
result is an acknowledgement-only retry: do not rewrite or restore its payload,
including if bytes disappear while an already-admitted operation is processing.
A different current revision is `conflict`. A fresh Put must first pass
`verify_bundle`, which rejects an expired card even if a historical retry would
match the slot. Reconcile expired attempts using metadata Get; the pure state
planner grants no exception to current authorization. An old signed Put cannot
be reattached to a newer expected revision.

The Put reply contains the resulting slot metadata and item id, not card bytes.
It can acknowledge an admitted item whose own expiry has since passed, provided
the reply's access checks still permit the metadata. A new expired Put is refused;
use metadata Get to reconcile after an expired attempt or unknown outcome.

### Get

With `include_item: false`, return slot metadata only, including an expired Live
head. This lets a writer recover its own CAS revision without receiving whole-board
read access. The reply echoes the mode and contains no item bytes.

With `include_item: true`, require board-read access. Return the original signed
card only while its precise expiry remains in the future and it matches the
exact Live authority. Empty/Deleted/expired heads have `item: null`. A missing
payload for an unexpired Live head is `retry`, not an authoritative `not_found`
or permission to reset the slot. An unknown/unallocated slot is not an empty slot.

### List

Use a DynamoDB Query under the authenticated board key, never a whole-table scan.
Bound both work and output; stop before the complete signed reply exceeds its byte
cap even when fewer than the requested item count fit. Return current unexpired
writer-signed cards sorted uniquely by slot generation. Verify their binding to
the durable slot authorities before disclosure.

The opaque service-authenticated cursor binds scope, subject/app, lease/policy
and query parameters, with an expiry no later than authorization. It conveys no
permission by itself. An empty filtered page may still have `next`; continue
until it is null. Listing is not an atomic membership snapshot: clients deduplicate
by slot/revision and cannot infer complete membership from one page.

### Delete and retry

`api::delete_id` binds scope, subject, slot and expected predecessor revision,
independently of renewed request deadlines. `plan_delete` advances the authority
once and removes the payload atomically, including a first deletion of a reserved
Empty slot. Exact completed retries return the same tombstone. Deletion never
returns a slot to reusable revision zero.

On timeout, reconcile the same operation or read current slot metadata. A provider
timeout is not evidence that nothing committed. Once another revision wins, the
current state may no longer prove an older operation's outcome; do not invent
success, roll back the slot or create a new allocation implicitly.

## 5. Encrypted card profile

The `Item` consists of its public `Header`, explicit cipher suite, payload nonce,
ciphertext/tag and recipient key wrappers. ExeMem sees routing, size and timing
metadata but has no payload decryption key. Its framing checks do not prove the
meaning of arbitrary encrypted data; recipients authenticate and interpret it.

For the v1 suite, the SDK generates a fresh random 32-byte payload key and 12-byte
nonce, encrypts the app payload once with AES-256-GCM, and uses
`Item::payload_aad()` as associated data. Every recipient gets a separate wrapping
of that payload key to an authenticated X25519 public key.

The Rust `item` module defines the exact `KEY_WRAP_SALT`, `key_wrap_info` and
`key_aad`. Derive the 32-byte wrapping key with HKDF-SHA256 from an ephemeral
X25519 shared secret, reject noncontributory/all-zero DH output, use the specified
salt/info and a fresh 12-byte wrapping nonce, then AES-GCM encrypt the payload key.
The AAD binds the complete payload descriptor and recipient identity without a
circular dependency on wrapping ciphertext. Sign the full completed item last.

Recipient identity-to-encryption-key proofs and secure key custody belong to the
app/SDK bootstrap. The service-signed lease provides one such scoped binding;
never accept a peer-supplied key solely because its bytes are well formed. V1
has no shared group key, anonymous discovery or forward-secrecy claim. Retaining
old keys or previously delivered ciphertext is independent of fresh access.
The crate defines this profile and its byte derivations; it performs no random
key generation, encryption, network operation or private-key storage.

Each app defines the encrypted plaintext's format and version. A LastDB adapter
can carry its signed contact inside that plaintext and verify the inner identity,
database binding and current grants after decryption. Those application checks
do not become generic bulletin-service rules.

## 6. DynamoDB storage, atomicity and TTL

Use one table with separate key families for account/board provisioning,
permanent slot authority and encrypted payload rows. Derive keys server-side
from verified scope/slot identifiers. Every current slot has exactly one fixed
writer and generation, independent of which apps share the board.

The board partition key is `SVC#<service_id>#ACCT#<account_id>#AE#<account_epoch>`
followed by `#BOARD#<board_id>#BE#<board_epoch>`. Within that partition use
`CONTROL#<slot_id>#GEN#<generation>` for the permanent `SlotRecord` and
`CARD#<slot_id>#GEN#<generation>` for its payload. The payload row contains the
exact `Signed<Item>`, its digest and a numeric `expires_at` TTL attribute derived
by the service. Query only the `CARD#` sort-key prefix. Account-wide allocation
has its own account-keyed authority; a board partition is not a separate budget.

**Do not put TTL on the sole account/board/slot authority.** TTL deletes complete
items. Keep the finite slot's revision/generation and Empty/Live/Deleted fence in
a non-TTL control row; store the encrypted card in its own payload row with TTL.

For a new Put, `TransactWriteItems` conditionally updates the slot authority at
the expected predecessor and writes the exact payload row. Delete updates that
same authority and deletes the payload in one transaction. Put conditions on
the Update action itself: DynamoDB does not allow separately ConditionCheck-ing
and updating the same item in one transaction. Use a single region/account as
the authority; global-table conflict behavior is outside v1.
[AWS transaction semantics](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html).

`Item::ttl_seconds()` rounds the precise millisecond expiry **up** to numeric
Unix-epoch seconds. Readers always enforce the signed millisecond expiry and
current access. TTL deletion is eventual, commonly within days; it neither
renews a grant nor proves that a slot was never used. Its deletion of payload
bytes never clears the permanent replay fence. No TTL event authorizes deletion
of LastDB R2 logs/snapshots or B2 blobs.
[AWS TTL behavior](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html).

Qualify transaction conflicts, TTL races, strong reads and unknown provider
outcomes before activation. Reserve permanent control rows in finite account-wide
capacity; a per-request/card byte cap alone does not bound aggregate storage.

## 7. Replies, errors and activation

Normal replies are `Signed<reply::Reply>`, binding scope, actor, exact signed
request digest, service issue time and a typed result. `reply::verify_reply`
checks issuer and operation/result bindings. That is historical evidence, not a
replacement for current lease and payload-expiry checks before disclosure/use.

Stable refusal codes are `version`, `invalid`, `unauthorized`, `expired`,
`not_found`, `conflict`, `too_large`, `quota`, `rate_limited` and `retry`.
Successful typed results use HTTP200; `RefusalCode::http_status()` fixes error
statuses: 400 for version/invalid, 401 unauthorized, 403 expired/quota,
404 not-found, 409 conflict, 413 too-large, 429 rate-limited and 503 retry.
Only transient rate/retry responses may carry a positive `retry_after_ms`; waiting
never extends permission. After an uncertain write, reconcile rather than assuming
that an error response proves no commit occurred.
Malformed or unauthenticatable input may not yield a bindable signed reply;
`error::ErrorResponse` is the small unsigned pre-authentication HTTP response.
Trust it only through the configured HTTPS endpoint, never as a state receipt.
Never echo raw provider errors, credentials, plaintext or arbitrary input.

This contract-only change registers no endpoint, creates no table, bumps no
ExeMem submodule and deploys no service. Before runtime adoption, add generated
schema/compatibility enforcement, implement trusted owner/payment/provisioning
and lease issuance, build the DDB adapter and client crypto profile from these
types, then run bounded cloud operations and app-isolation/expiry/retry recovery
through the actual service. Existing required CI gates remain in force; tests
remain retired. The earlier filesystem/loopback spike is supporting flow evidence,
not proof of this cloud implementation or encryption-profile interoperability.

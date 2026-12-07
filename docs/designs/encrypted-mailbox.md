# Encrypted mailbox

LastDB provides a generic encrypted mailbox capability. People owns invitations,
contacts, single-use recipient selection, invitation deadlines and acceptance.
VectorPlace uses People. LastDB Cloud stores opaque encrypted objects and checks upload
eligibility; it does not parse app messages or issue database grants.

The native invitation preview, its background policy worker and its install/redeem
CLI are retired. Its on-disk directories remain untouched. Ordinary People consent
and normal LastDB read links retain their existing formats.

## App capability

An app declares the `mailbox` extension and calls `POST /v1/x/mailbox` on its
restricted capability socket. The node advertises the extension in
`GET /api/version`. Mailbox is on by default; an explicit process or home opt-out
still refuses the capability. See the [App API](../app-api.md#opaque-mailbox-extension)
for request and reply fields.

The operations are `identity`, `sign`, `verify`, `seal`, `open`,
`register_voucher`, `upload`, and `fetch`. They contain no invitation, role,
database, membership, or recipient-selection policy.

`identity` returns public node and encryption keys, the device id and environment.
Private node keys stay in LastDB. Signed app statements use the fixed
`lastdb-app-mailbox-v1` domain and authenticate the calling app id, purpose and
opaque JSON payload. A signed app label does not prove which remote executable ran.

Sealed plaintext includes an authenticated app namespace. `open` exposes plaintext
only when that namespace matches the calling app, so a mailbox grant cannot open
another app's message. Applications persist exact sealed bytes before upload;
sealing the same plaintext again produces a different object.

## Stable object framing

Objects retain the existing envelope. Canonical JSON `ObjectHeader` is followed
by the seal trailer. The header carries `version`, `kind`, `address`, and
`issued_at_ms`; the time is a canonical decimal string. The associated data is
the canonical header bytes.

- `mailbox`: ephemeral X25519 public key (32 bytes), envelope version byte,
  nonce (12 bytes), ciphertext, and authentication tag (16 bytes).
- `deliver`: envelope version byte, nonce (12 bytes), ciphertext, and
  authentication tag (16 bytes).

The existing X25519/HKDF/AES-GCM framing, contact and Deliver link formats,
signature machinery, `m/` and `d/` object prefixes, and size limits are unchanged.
Mailbox objects hold at most 64 KiB; Deliver objects hold at most 10 MiB.
Applications choose opaque addresses and define their own signed messages.

## Opaque cloud transport

Paid accounts register voucher hashes and upload objects. A voucher authorizes
one bounded upload to a fixed address without requiring an account at redemption.
The cloud binds address, size and SHA-256 to the upload reservation. Identical
retries can obtain a renewed upload URL without a second charge; changed bytes
conflict. Presigned URL validity cannot exceed the original permission deadline.

The service retains its deployed transport paths: `/mailbox/v1/upload`,
`/mailbox/v1/voucher`, and the legacy-named `/mailbox/v1/invite-upload` alias for
opaque voucher uploads. That path name and the voucher hash domain remain stable;
neither gives LastDB Cloud knowledge of an invitation. The canonical transport fields
and bounds are in [lastdb_cloud_api](../../contracts/lastdb_cloud_api/src/mailbox.rs).

A public GET by secret object address needs no account. There is no public object
listing. A write-once upload retry succeeds only when the complete fetched object
matches the exact sealed bytes. A different object conflicts. Missing public
confirmation remains retryable because CDN negative caches can briefly outlive a
successful PUT. No cloud service receives a decryption key.

DEV endpoints load at runtime from the protected DEV profile. Apps select a known
environment; they cannot provide arbitrary mailbox hosts through this API.
The profile accepts the earlier `exemem_api` spelling of `cloud_api`. When both
names are supplied their values must match; neither supplies an endpoint default.

## Database authority stays in LastDB

Applications request ordinary publisher-signed grants through the `databases`
extension. A stable `Idempotency-Key` binds one recipient and the exact finite
grant parameters, with its acknowledgement committed atomically beside the entry.
A retry returns that acknowledgement; changed parameters conflict.

The acknowledgement means local durability. `publication_status` checks that
exact grant's hash, this node/device and sequence against its durable relay upload
checkpoint. People waits for publication before uploading acceptance. A recipient
then accepts the opaque normal read link through the existing database API and
waits for native verification and materialization before declaring the join ready.

A received database keeps the relay selected by its read material's environment,
so an unpaid recipient can synchronize it without enabling personal cloud backup.
There is no direct node transport and no LastDB Cloud-issued membership grant.

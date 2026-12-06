# Encrypted bulletin-board cloud API — proposal

Status: **superseded for invitations and Deliver** by the approved
[encrypted mailbox](encrypted-mailbox.md) design (fixed secret addresses `m/<hex>`
and `d/<hex>`, no daily rotation, no gossip contact cards; gossip was withdrawn on
2026-12-06 and sync stays on the relay). The contract-only bulletin DTOs and
`/bulletin/v1/*` OpenAPI routes stay in
[`contracts/exemem_cloud_api/src/bulletin.rs`](../../contracts/exemem_cloud_api/src/bulletin.rs)
with the existing OpenAPI snapshot and compatibility gate; no bulletin handler is
deployed. Reuse ExeMem identity and recipient-encryption primitives if a board
handler is ever implemented.

The board carries encrypted discovery announcements for multiple apps. Normal
LastDB mutation hints travel directly between peers; R2 stores logs/catch-up/restore
and B2 stores file blobs.

## API

All calls use HTTPS and ExeMem authentication. Board permissions bind the account,
board, epoch, authenticated app and subject; an unsigned app ID grants no access.
Owner policy can explicitly share a board across apps.

Posting or renewing a card (`put`) requires a currently paid ExeMem account.
The server checks billing on every Put and returns HTTP 403 with the existing
`PAID_ACCOUNT_REQUIRED` code if unpaid. Authentication alone does not permit posting.
Payload Get/List use current read permissions; payment is not an additional read
requirement. Owners can Get their own revision metadata without board-read authority
and delete their own slots after payment ends. Existing cards retain their
original expiry and remain subject to current read permissions.

| POST route | Request fields | Response |
| --- | --- | --- |
| `/bulletin/v1/put` | `board_id`, `epoch`, `slot`, `expected_revision`, `expires_at_ms`, `envelope` | `revision`, `item_id` |
| `/bulletin/v1/get` | `board_id`, `epoch`, `slot`, `include_item` | Slot metadata and optionally its current encrypted item |
| `/bulletin/v1/list` | `board_id`, `epoch`, `cursor`, `limit` | `items`, `next_cursor` |
| `/bulletin/v1/delete` | `board_id`, `epoch`, `slot`, `expected_revision`, `expires_at_ms` | Resulting revision and deletion marker |

The account and writer identities come from authentication. The service checks
that the requested board and slot are authorized. Times and revisions use decimal
strings in JSON to preserve integer precision. `envelope` is opaque, versioned
recipient-encrypted bytes; the service does not interpret the app payload.

## Publish and read rules

- A writer replaces its own allocated slot only at the expected revision.
  The authenticated HTTPS request binds the operation, scope, body, precondition and
  absolute deadline (`expires_at_ms` for Put and Delete). An exact completed retry acknowledges the existing result;
  it does not recreate expired payloads or overwrite a newer revision.
- Readers obtain currently authorized, unexpired items. Metadata-only Get lets
  a writer recover its own revision without whole-board read permission.
- List is a bounded board-key Query. Empty filtered pages may still have a
  continuation; clients deduplicate by slot/revision. It is not a membership snapshot.
- Start with at most 32 KiB per encoded announcement, a two-minute maximum
  lifetime, and 16 items per page plus a 256 KiB complete-response cap. Enforce
  finite account/board/slot allocations and request-rate limits.
- SDK encryption/signing binds scope, writer, slot, revision and expiry into the envelope.
  Authenticate recipient keys and cap expiry by current writer authority; encryption grants no service access. Routing metadata remains visible.

## DynamoDB and expiry

Use one table, partitioned by account/board/epoch, with separate key families for
slot revision metadata and encrypted payloads. Keep slot fences outside TTL;
conditionally update the fence and payload together with `TransactWriteItems`.
Delete clears the payload and advances the fence, including deletion of an empty
allocated slot. Do not reset a used slot to revision zero.

The payload's TTL is numeric Unix-epoch seconds, rounded up from its precise
expiry. The API checks the signed expiry and current permission before responding.
DynamoDB TTL is eventual cleanup, commonly within days; it is not the access timer.
Expiry or deletion must not permit an older still-valid write to recreate a card.
[AWS TTL documentation](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html).

## Errors and retries

Use stable codes: `invalid`, `unauthorized`, `expired`, `not_found`, `conflict`,
`too_large`, `quota`, `rate_limited`, `retry`, plus `PAID_ACCOUNT_REQUIRED` for unpaid
posts. Errors use the existing `CloudApiError` envelope. A conflict returns no success;
read current metadata before choosing a new revision. A timeout means the write
outcome may be unknown: reconcile the same operation or read its slot metadata.
Never infer an unused slot from missing TTL payload bytes.

## Implementation boundary

Implement a small ExeMem handler and DynamoDB adapter using these shared types,
and reuse existing crypto in the client.
No new crypto implementation, protocol framework or runtime activation is part
of this proposal. Qualify real service authorization, isolation, conditional
updates, TTL and retry behavior before using it for production discovery.
